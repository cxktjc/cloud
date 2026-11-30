"""Durable leg reservation, shared-symbol partial fills and cap accounting."""
from pathlib import Path
import tempfile
import time
import unittest

from v9711_live import config as cfg
from v9711_live.execution.client import OwnershipLedger
from v9711_live.execution.dual_book import DualBook


class DualBookTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.ledger = OwnershipLedger(root/'intents.json', root/'state.json')
        self.ledger.state['realized_balance'] = 100.
        self.book = DualBook(self.ledger)
        self.bar = int(time.time()*1000)//180000*180000

    def row(self, leg, symbol='X'):
        return dict(symbol=symbol, strategy_leg=leg, order_bar_open_ms=self.bar,
                    limit_price=97.5 if leg == 'NEW' else 97., exit_due_epoch=self.bar/1000+1080)

    def reserve(self, leg, symbol='X', *, minimum=0.):
        return self.book.reserve(self.row(leg, symbol), prices={'X': 98., 'Y': 98.},
            prepare=lambda symbol, limit, amount: dict(ok=True, price=str(limit), qty=str(max(amount, minimum)/limit)))

    def test_pair_has_distinct_durable_cids_and_restart_reservations(self):
        self.ledger.enable_background(incremental=True)
        try:
            with self.ledger.batch_saves(), self.ledger.dispatch_group():
                new, base = self.reserve('NEW'), self.reserve('BASE')
            receipt = self.ledger.flush_pending().result(2)
            self.assertEqual(receipt.reservations, frozenset(('X', r['client_order_id']) for r in (new, base)))
            restored = OwnershipLedger(self.ledger.path, self.ledger.state_path)
            self.assertEqual(len(restored.state['tracked_orders']), 2)
            self.assertTrue(all(restored.owns_client(row['client_order_id']) for row in (new, base)))
        finally:
            self.ledger.close_background()

    def test_partial_fill_keeps_full_pending_exposure_and_counts_one_leg(self):
        row = self.reserve('NEW')
        key = row['book_key']
        self.book.positions[key] = dict(row, quantity=row['qty']/2, entry_price=97.5)
        self.assertEqual(len(self.book.occupied()), 1)
        self.assertGreater(self.book.exposure({'X': 98.}), 50.)
        self.assertAlmostEqual(self.book.exposure({'X': 98.}), row['qty']*98.)

    def test_duplicate_leg_different_bar_and_minimum_uplift_cannot_overreserve(self):
        self.assertIsNotNone(self.reserve('NEW'))
        self.assertIsNone(self.reserve('NEW'))
        self.bar += 180000
        self.assertIsNone(self.reserve('BASE'))
        self.assertIsNone(self.reserve('NEW', symbol='Y', minimum=120.))
        self.assertEqual(len(self.book.orders), 1)

    def test_legacy_slots_migrate_without_repricing_and_block_new_dual_exposure(self):
        ledger = OwnershipLedger(self.ledger.path.parent/'oldi', self.ledger.path.parent/'olds')
        pos = dict(symbol='X', quantity=2., entry_price=3., entry_client_order_id='owned_entry',
                   exit_due_epoch=12345., close_client_order_id='old_close', close_status='UNKNOWN')
        ledger.state['owned_positions']['X'] = dict(pos)
        book = DualBook(ledger)
        migrated = book.positions['owned_entry']
        for key, value in pos.items():
            self.assertEqual(migrated[key], value)
        self.assertEqual(migrated['strategy_leg'], 'LEGACY')
        self.assertIsNone(book.reserve(self.row('NEW'), prices={'X': 3.}, prepare=lambda *a: self.fail('legacy exposure must drain')))

    def test_four_stopped_slot_locks_block_new_orders_until_next_bar(self):
        self.ledger.state['dual_slot_locks'] = {str(i): time.time()+10 for i in range(4)}
        self.assertIsNone(self.reserve('NEW'))
        self.ledger.state['dual_slot_locks'] = {str(i): time.time()-1 for i in range(4)}
        self.assertIsNotNone(self.reserve('NEW'))
