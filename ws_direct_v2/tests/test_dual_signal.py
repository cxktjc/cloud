"""Past-only dual templates, warmup gating, migration and bounded DB demand."""
from dataclasses import replace
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from tests import test_signal_follow_v2 as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.dual_features import DualThreshold
from v9711_live.dual_model import DualModel
from v9711_live.dual_signal import DualSignal, build_dual_candidates
from v9711_live.market_data import Bar, KlineStatus
from collectors.kline_open_snapshot import OpenSnapshot


class DualSignalTests(unittest.TestCase):
    def setUp(self):
        self.case = fixtures.SignalFollowTests('test_uses_original_signal_price_without_normal_gap_gate')
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.bar = self.case.bar
        self.rows = [Bar(t, 100., 101., 99.5, 100., 1.)
            for t in range(self.bar-96*cfg.BAR_MS, self.bar, cfg.BAR_MS)]
        self.thresholds = DualThreshold('202611', 20., 10., '202610', 17)

    def test_q08_pair_q08_to_q20_single_and_past_only_dvol(self):
        bars = {'X': self.rows, 'Y': [replace(b, quote_volume=15.) for b in self.rows]}
        rows, status = build_dual_candidates(bars, bars, self.bar, self.thresholds, price_reference='previous_close')
        self.assertEqual(status, 'ready')
        self.assertEqual([(r['symbol'], r['strategy_leg']) for r in rows], [('X', 'NEW'), ('X', 'BASE'), ('Y', 'BASE')])
        self.assertEqual([r['limit_price'] for r in rows], [97.5, 97., 97.])
        bars['X'] = [replace(b, low=97.) for b in self.rows]
        rows, _ = build_dual_candidates(bars, bars, self.bar, self.thresholds, price_reference='previous_close')
        self.assertEqual({r['symbol'] for r in rows}, {'Y'})

    def test_current_open_mode_waits_for_real_open_and_never_uses_completed_bar_as_proxy(self):
        rows, _ = build_dual_candidates({'X': self.rows}, ['X'], self.bar, self.thresholds,
                                        price_reference='bar_open', opens={})
        self.assertFalse(rows)
        rows, _ = build_dual_candidates({'X': self.rows}, ['X'], self.bar, self.thresholds,
                                        price_reference='bar_open', opens={'X': 200.})
        self.assertEqual([r['limit_price'] for r in rows], [195., 194.])

    def signal(self):
        signal = DualSignal(warmup_file=cfg.DUAL_WARMUP_FILE)
        signal.symbols = ('X',)
        signal.store.bars = {'X': list(self.rows)}
        signal.store.update = Mock(return_value=0)
        signal.store.read_window = Mock(side_effect=AssertionError('unexpected DB history request'))
        signal.view = Mock()
        signal.warmup.for_bar = Mock(return_value=self.thresholds)
        signal.book.state['dual_effective_bar_open_ms'] = 0
        stamp = self.bar-cfg.BAR_MS
        status = KlineStatus(stamp, 1, 1, ('X',),
            datetime.fromtimestamp(self.case.now, timezone.utc).isoformat(), 'test')
        signal.status_reader.read = Mock(return_value=status)
        return signal

    def test_same_status_heartbeat_does_not_repeat_mysql_reads_or_model_entries(self):
        signal = self.signal()
        first, second = signal.step(), signal.step()
        self.assertTrue(first['signal_ready'])
        self.assertEqual(len(first['candidate_templates']), 2)
        self.assertEqual(first['signal_revision'], second['signal_revision'])
        signal.store.update.assert_called_once()
        signal.store.read_window.assert_not_called()
        risk = json.loads((cfg.STATE_DIR/'dual_risk_bars.json').read_text())
        self.assertLessEqual(len(risk['bars']['X']), 8)

    def test_missing_month_warmup_suspends_new_entries_and_keeps_book(self):
        signal = self.signal()
        signal.warmup.for_bar.return_value = None
        result = signal.step()
        self.assertFalse(result['signal_ready'])
        self.assertEqual(result['candidate_templates'], [])
        self.assertEqual(signal.book.state['cash'], cfg.EQUITY0)

    def test_legacy_signal_positions_preserve_due_and_funds_until_their_original_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'book.json'
            legacy = dict(model='v9712_previous_close_d025_cs_q90_s24_503020', session_id='original',
                initial_equity=100., realized_balance=100., last_processed_bar_open_ms=0,
                positions={'X': dict(symbol='X', position_id='legacy-X', quantity=2., entry_price=1.,
                    entry_bar_open_ms=0, exit_due_ms=360000, exit_due_epoch=360., last_close=1.)})
            atomic_write_json(path, legacy)
            original = path.read_bytes()
            model = DualModel(path)
            self.assertEqual(path.with_name(path.name+'.pre_dual_final.bak').read_bytes(), original)
            self.assertEqual(model.positions['legacy-X']['exit_due_epoch'], 360.)
            bar = Bar(180000, 1., 2., .9, 1.01, 1.)
            events = model.advance_bar(180000, {'X': bar}, [dict(symbol='Y', strategy_leg='NEW', limit_price=1.)])
            self.assertEqual([e['action'] for e in events], ['exit'])
            self.assertAlmostEqual(model.snapshot()['equity'], 100+2*.01-2*(1+1.01)*.0005)

    def test_late_missing_calendar_bar_repairs_with_one_bounded_read(self):
        signal = self.signal()
        missing = self.rows[-10]
        signal.store.bars['X'] = [b for b in self.rows if b != missing]
        self.assertFalse(signal.step()['signal_ready'])
        signal.store.read_window.side_effect = None
        signal.store.read_window.return_value = {'X': [missing]}
        self.assertTrue(signal.step()['signal_ready'])
        signal.step()
        signal.store.update.assert_called_once()
        args = signal.store.read_window.call_args.args
        self.assertEqual(args[2]-args[1], 95*cfg.BAR_MS)
        signal.store.read_window.assert_called_once()


class OpenSnapshotTests(unittest.IsolatedAsyncioTestCase):
    async def test_one_current_open_file_no_history_or_database_writes(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'opens.json'
            mirror = OpenSnapshot(path)
            for symbol in ('X', 'Y'):
                mirror.observe(SimpleNamespace(symbol=symbol, open_time=180000, open_price=100.))
            await mirror.publish()
            data = json.loads(path.read_text())
            self.assertEqual(data['opens'], {'X': 100., 'Y': 100.})
            mirror.observe(SimpleNamespace(symbol='X', open_time=360000, open_price=200.))
            mirror.observe(SimpleNamespace(symbol='OLD', open_time=180000, open_price=1.))
            await mirror.publish()
            self.assertEqual(json.loads(path.read_text())['opens'], {'X': 200.})
