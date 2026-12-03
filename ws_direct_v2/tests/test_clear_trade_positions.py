"""Local-only maintenance: exact preservation, process exclusion and store recovery."""
from copy import deepcopy
from contextlib import redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

from scripts import clear_trade_positions as clear
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.client import OwnershipLedger
from v9711_live.execution.durable_writer import store_paths
from v9711_live.execution.journal_store import artifacts
from v9711_live.storage import SingleWriter


class ClearTradePositionsTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.state_dir = self.root/'state'
        self.state_dir.mkdir()
        self.path = self.state_dir/'execution_ledger.json'
        self.state = dict(strategy_version=cfg.DUAL_VERSION,
            owned_positions={'old-new': dict(symbol='XUSDT', strategy_leg='NEW', quantity=2,
                book_key='old-new', entry_client_order_id='v9712l_entry_old_new'),
                'old-base': dict(symbol='XUSDT', strategy_leg='BASE', quantity=3,
                book_key='old-base', entry_client_order_id='v9712l_entry_old_base')},
            tracked_orders={'pending': dict(symbol='YUSDT', client_order_id='v9712l_entry_pending',
                book_key='pending', accounted_entry_qty=1, qty=2)}, realized_balance=12.34,
            book_initial_equity=15., dual_slot_locks={'old-lock':123.},
            reopen_until_epoch={'XUSDT':456.}, dual_close_history={'closed':{'quantity':7}},
            dual_entry_outcomes={'old-plan':{'status':'FILLED'}}, custom={'keep':[1,2]})
        self.payload = dict(schema_version=1, component='execution', updated_at_epoch=123., state=self.state)
        atomic_write_json(self.path, self.payload)
        self.intents = {'c:v9712l_entry_pending':dict(symbol='YUSDT',kind='entry',
            client_order_id='v9712l_entry_pending')}
        atomic_write_json(self.state_dir/'execution_intents.json', {'intents':self.intents})
        for name in ('signal_portfolio.json','desired_orders_ws.json','execution_feedback.json','WS_MIGRATION.json'):
            (self.state_dir/name).write_text('{"untouched":true}', encoding='utf-8')

    def files(self):
        return {p.name:p.read_bytes() for p in self.state_dir.iterdir() if p.is_file() and p.name != 'trade.lock'}

    def assert_only_positions_changed(self, before):
        expected = deepcopy(before)
        expected['state']['owned_positions'] = {}
        self.assertEqual(json.loads(self.path.read_text(encoding='utf-8')), expected)

    def test_preview_is_read_only_and_does_not_create_a_lock_or_backup(self):
        before = self.files()
        result = clear.clear_positions(self.state_dir)
        self.assertFalse(result['applied'])
        self.assertEqual(result['position_count'],2)
        self.assertEqual(self.files(),before)
        self.assertFalse((self.state_dir/'trade.lock').exists())
        self.assertFalse((self.state_dir/'execution_backups').exists())

    def test_command_line_previews_by_default_and_requires_apply_to_write(self):
        for args, applied in (([], False), (['--apply'], True)):
            output = io.StringIO()
            with patch.object(clear.cfg,'STATE_DIR',self.state_dir), \
                 patch.object(sys,'argv',['clear_trade_positions',*args]), redirect_stdout(output):
                self.assertEqual(clear.main(),0)
            self.assertEqual(json.loads(output.getvalue())['applied'],applied)
            positions=json.loads(self.path.read_text(encoding='utf-8'))['state']['owned_positions']
            self.assertEqual(bool(positions),not applied)

    def test_apply_preserves_every_other_field_file_and_exact_backup(self):
        before = self.files()
        result = clear.clear_positions(self.state_dir,apply=True)
        self.assertTrue(result['applied'])
        self.assert_only_positions_changed(self.payload)
        for name, raw in before.items():
            if name != self.path.name:
                self.assertEqual((self.state_dir/name).read_bytes(), raw, name)
        backup = Path(result['backup'])
        for name in ('execution_ledger.json','execution_intents.json'):
            self.assertEqual((backup/name).read_bytes(),before[name])
        manifest = json.loads((backup/'manifest.json').read_text(encoding='utf-8'))
        self.assertEqual(manifest['removed_positions'],self.state['owned_positions'])
        for name, digest in manifest['backup_sha256'].items():
            self.assertEqual(hashlib.sha256((backup/name).read_bytes()).hexdigest(),digest)
        restored = OwnershipLedger(self.state_dir/'execution_intents.json',self.path)
        self.assertFalse(restored.state['owned_positions'])
        self.assertEqual(restored.intents,self.intents)
        after = self.files()
        again = clear.clear_positions(self.state_dir,apply=True)
        self.assertFalse(again['applied'])
        self.assertTrue(again['already_empty'])
        self.assertEqual(self.files(),after)
        self.assertEqual(len(list((self.state_dir/'execution_backups').iterdir())),1)

    def test_live_trade_lock_blocks_apply_without_accounting_writes(self):
        before = self.files()
        with SingleWriter(self.state_dir/'trade.lock'):
            self.assertEqual(clear.clear_positions(self.state_dir)['position_count'],2)
            with self.assertRaisesRegex(RuntimeError,'another process holds'):
                clear.clear_positions(self.state_dir,apply=True)
        self.assertEqual(self.files(),before)
        self.assertFalse((self.state_dir/'execution_backups').exists())

    def test_invalid_ledger_and_interrupted_operation_are_not_overwritten(self):
        for value in ({'state':{'owned_positions':[]}}, ['not-an-object'],
                      dict(execution_bundle_version=99,state={'owned_positions':{}},intents={}),
                      dict(execution_journal_store='invalid-epoch')):
            atomic_write_json(self.path,value)
            before=self.files()
            with self.assertRaises((ValueError,RuntimeError)):
                clear.clear_positions(self.state_dir,apply=True)
            self.assertEqual(self.files(),before)
        atomic_write_json(self.path,self.payload)
        (self.state_dir/'.migration_in_progress').write_text('pending')
        with self.assertRaisesRegex(RuntimeError,'interrupted operation'):
            clear.clear_positions(self.state_dir,apply=True)
        self.assertFalse((self.state_dir/'execution_backups').exists())

    def test_backup_or_commit_failure_preserves_the_original_ledger(self):
        before = self.files()
        with patch.object(clear,'_backup_file',side_effect=OSError('disk full')):
            with self.assertRaisesRegex(OSError,'disk full'):
                clear.clear_positions(self.state_dir,apply=True)
        self.assertEqual(self.files(),before)
        original=clear.atomic_write_json
        def fail_commit(path,payload):
            if path == self.path: raise OSError('replace failed')
            original(path,payload)
        with patch.object(clear,'atomic_write_json',side_effect=fail_commit):
            with self.assertRaisesRegex(OSError,'replace failed'):
                clear.clear_positions(self.state_dir,apply=True)
        self.assertEqual(self.files(),before)

    def test_slot_and_journal_recover_latest_state_and_keep_other_artifacts(self):
        for mode in ('slots','journal'):
            with self.subTest(mode=mode):
                live=self.root/mode
                live.mkdir()
                ledger=OwnershipLedger(live/'execution_intents.json',live/'execution_ledger.json')
                ledger.state=deepcopy(self.state)
                ledger.intents=deepcopy(self.intents)
                ledger.enable_background(persistent_slots=mode=='slots',incremental=mode=='journal')
                self.addCleanup(ledger.close_background)
                ledger.flush()
                # Latest data differs from the seed/compatibility view.
                ledger.state['realized_balance']=19.87
                ledger.intents['c:v9712l_entry_latest']={'client_order_id':'v9712l_entry_latest','kind':'entry'}
                ledger.flush()
                ledger.flush_pending().result(3)
                stopped=self.root/(mode+'-stopped')
                # Copy a complete durable store before graceful close exports it.
                # The maintenance command operates only on this isolated copy.
                shutil.copytree(live,stopped)
                ledger.close_background()
                path=stopped/'execution_ledger.json'
                marker=json.loads(path.read_text(encoding='utf-8'))
                self.assertIn('execution_journal_store' if mode=='journal' else 'execution_dispatch_store',marker)
                before=clear.resolve_store(marker,path)
                old_files={p.name:p.read_bytes() for p in (*store_paths(path),*artifacts(path)) if p.exists()}
                result=clear.clear_positions(stopped,apply=True)
                expected=deepcopy(before)
                expected['state']['owned_positions']={}
                self.assertEqual(json.loads(path.read_text(encoding='utf-8')),expected)
                recovered=OwnershipLedger(stopped/'execution_intents.json',path)
                self.assertFalse(recovered.state['owned_positions'])
                self.assertEqual(recovered.state['realized_balance'],19.87)
                self.assertIn('c:v9712l_entry_latest',recovered.intents)
                for name,raw in old_files.items():
                    self.assertEqual((stopped/name).read_bytes(),raw)
                    self.assertEqual((Path(result['backup'])/name).read_bytes(),raw)


if __name__ == '__main__':
    unittest.main()
