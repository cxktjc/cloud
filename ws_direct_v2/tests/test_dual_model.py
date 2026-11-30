"""Synthetic reference parity and independent retained-leg accounting."""
import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

from v9711_live.dual_model import DualModel, entry_weight
from v9711_live.market_data import Bar


class DualModelTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)/'book.json'
        self.book = DualModel(self.path, initial_equity=100.)

    @staticmethod
    def candidate(leg, symbol='X'):
        return dict(symbol=symbol, strategy_leg=leg, limit_price=97.5 if leg == 'NEW' else 97.)

    def advance(self, b, *, op=100., hi=100., lo=99., cl=100., candidates=()):
        bar = Bar(b*180000, op, hi, lo, cl, 100.)
        return self.book.advance_bar(b*180000, {'X': bar, 'Y': bar, 'Z': bar}, candidates)

    def test_two_legs_have_independent_identity_and_base_exits_next_open(self):
        self.advance(20, lo=97., candidates=[self.candidate('NEW'), self.candidate('BASE')])
        self.assertEqual(len(self.book.positions), 2)
        self.assertEqual({p['request_weight'] for p in self.book.positions.values()}, {.5})
        result = self.advance(21)
        self.assertEqual([(r['strategy_leg'], r['exit_reason']) for r in result],
                         [('BASE', 'BASE_FAST_NEXT_OPEN')])
        self.assertEqual(len(self.book.positions), 1)
        restored = DualModel(self.path)
        self.assertEqual(restored.state, self.book.state)
        self.assertEqual(self.book.advance_bar(21*180000, {}, []), [])

    def test_entry_bar_target_and_high_cannot_arm_early_trail(self):
        self.advance(20, hi=150., lo=97., candidates=[self.candidate('NEW')])
        self.assertEqual(len(self.book.positions), 1)
        pos = next(iter(self.book.positions.values()))
        self.assertEqual(pos['floor'], 0.)
        self.assertEqual(pos['peak_high'], 97.5)
        self.advance(21, hi=101., lo=99., cl=100.)
        self.assertAlmostEqual(next(iter(self.book.positions.values()))['floor'], 101.*.94)
        exits = self.advance(22, op=94., hi=96., lo=93., cl=95.)
        self.assertEqual(exits[0]['exit_reason'], 'POLICY_FLOOR_GAP')
        self.assertEqual(exits[0]['exit_price'], 94.)

    def test_stop_precedes_target_and_unknown_bar_does_not_advance(self):
        self.advance(20, lo=97., candidates=[self.candidate('NEW')])
        with self.assertRaisesRegex(RuntimeError, 'missing held-symbol'):
            self.book.advance_bar(21*180000, {})
        self.assertEqual(self.book.state['last_processed_bar_open_ms'], 20*180000)
        events = self.advance(21, hi=120., lo=70.)
        self.assertEqual(events[0]['exit_reason'], 'STOP_LIMIT_INTRABAR')
        self.assertAlmostEqual(events[0]['exit_price'], 97.5*.75)

    def test_exact_four_leg_cap_and_full_request_rejection(self):
        rows = [self.candidate('NEW', 'X'), self.candidate('BASE', 'X'),
                self.candidate('NEW', 'Y'), self.candidate('BASE', 'Y')]
        self.advance(20, lo=97., candidates=rows)
        self.assertEqual(len(self.book.positions), 4)  # fourth 50% request fits the user-approved 3x cap.
        self.assertEqual({p['symbol'] for p in self.book.positions.values()}, {'X', 'Y'})
        held = [dict(symbol=str(i), strategy_leg='NEW', entry_bar_open_ms=0) for i in range(4)]
        self.assertEqual(entry_weight(held, symbol='fresh', leg='NEW', bar_ms=180000), 0.)

    def test_entry_bar_stops_do_not_recycle_four_slots_within_the_same_bar(self):
        symbols = [str(i) for i in range(6)]
        bars = {s: Bar(20*180000, 100., 101., 70., 100., 10.) for s in symbols}
        events = self.book.advance_bar(20*180000, bars, [self.candidate('NEW', s) for s in symbols])
        self.assertEqual(len([e for e in events if e['action'] == 'entry']), 4)
        self.assertFalse(self.book.positions)
        self.assertEqual(len(self.book.state['slot_locks']), 4)

    def test_reference_engine_parity_on_complete_synthetic_paths(self):
        import numpy as np
        # The deployed package has no dependency on the research workspace.
        reference = (Path(__file__).resolve().parents[4]/'deliverables'
            /'v20106_independent_long_short_20261028/e802_config_c_mysql_20261112'
            /'dual_final_code_only_20261130/lib/config_c_exit_dual_final.py')
        if not reference.is_file():
            self.skipTest('local reference source unavailable in standalone deployment')
        # Frozen reference is 1.6x. Live default was explicitly raised to 3x;
        # compare the original cap here without rewriting research sources.
        self.book.gross_cap = 1.6
        sys.path.insert(0, str(reference.parent))
        try:
            spec = importlib.util.spec_from_file_location('dual_reference_parity', reference)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
        finally:
            sys.path.pop(0)
        count, nw = 45, 20
        O = np.full((count, 3), 100.)
        H, L, C = O+1., O-1., O.copy()
        # Two entry episodes, a gap stop and a trail from the previous bar.
        for b in (20, 30):
            L[b, :] = 97.
        O[23, 1], L[23, 1] = 70., 69.
        H[21, 0], L[22, 0], O[22, 0] = 101., 93., 94.
        base = [[0, 1, 2] if b in (20, 30) else [] for b in range(count)]
        new = [list(r) for r in base]
        result, trace = module.simulate(O, H, L, C, base, base, new, nw,
            [.5, .3, .2], .25, variant='dual_empty', trace=True,
            policy=dict(type='trail', scope='all', trail=.06, use_high=True, start_age=1, keep_tp=True))
        entries, exits = [], []
        for b in range(nw, count):
            rows = {str(j): Bar(b*180000, O[b,j], H[b,j], L[b,j], C[b,j], 10.) for j in range(3)}
            candidates = [self.candidate(leg, str(j)) for j in base[b] for leg in ('NEW', 'BASE')]
            for event in self.book.advance_bar(b*180000, rows, candidates):
                (entries if event['action'] == 'entry' else exits).append(event)
        self.assertEqual(len(entries), result['entries'])
        self.assertEqual(len(exits), result['trades'])
        self.assertAlmostEqual(self.book.snapshot()['equity'], 100*(1+result['ret_pct']/100), places=10)
        for actual, expected in zip(exits, trace['trades']):
            self.assertEqual(actual['strategy_leg'], expected['entry_mode'])
            self.assertEqual(int(actual['symbol']), expected['j'])
            self.assertEqual(actual['exit_reason'], expected['exit_reason'])
            self.assertAlmostEqual(actual['net_pnl'], expected['net_pnl'], places=10)
        # Entry-bar stops retain unavailable slots even though no leg remains.
        O = np.full((count, 6), 100.)
        H, L, C = O+1., O-1., O.copy()
        L[20, :] = 70.
        touches = [list(range(6)) if b == 20 else [] for b in range(count)]
        expected, _ = module.simulate(O, H, L, C, touches, touches, touches, nw,
            [.5, .3, .2], .25, variant='dual_empty', trace=True,
            policy=dict(type='trail', scope='all', trail=.06, use_high=True, start_age=1, keep_tp=True))
        stopped = DualModel(self.path.with_name('stopped.json'), initial_equity=100.,gross_cap=1.6)
        for b in range(nw, count):
            bars = {str(j): Bar(b*180000, O[b,j], H[b,j], L[b,j], C[b,j], 10.) for j in range(6)}
            stopped.advance_bar(b*180000, bars,
                [self.candidate(leg, str(j)) for j in touches[b] for leg in ('NEW', 'BASE')])
        self.assertEqual(stopped.state['total_entries'], expected['entries'])
        self.assertAlmostEqual(stopped.snapshot()['equity'], 100*(1+expected['ret_pct']/100), places=10)
