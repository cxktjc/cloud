import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from scripts.audit_dual_signal_trade_alignment import compare, load_state


class SignalTradeAlignmentAuditTests(unittest.TestCase):
    def test_read_only_report_correlates_closed_model_and_live_trade_by_plan_bar(self):
        signal = dict(positions={}, recent_trades=[dict(symbol='XUSDT', strategy_leg='NEW',
            entry_bar_open_ms=180000, entry_price=1., quantity=2., exit_bar_open_ms=360000,
            exit_price=.75, exit_reason='STOP_ENTRY_BAR', net_pnl=-.5)])
        trade = dict(owned_positions={'entry-cid':dict(symbol='XUSDT', strategy_leg='NEW',
            entry_bar_open_ms=180000, entry_client_order_id='entry-cid', entry_price=1., quantity=2.)},
            tracked_orders={}, dual_close_history={})
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            compare(signal, trade, ['XUSDT'])
        lines = output.getvalue().splitlines()
        alignment = json.loads(next(line for line in lines if '"status"' in line))
        self.assertEqual(alignment['status'], 'trade_only_open')
        self.assertEqual(alignment['signal_exit_history'][0]['exit_reason'], 'STOP_ENTRY_BAR')
        self.assertEqual(alignment['trade_position']['entry_cid'], 'entry-cid')

    def test_load_state_accepts_execution_bundle_or_plain_state(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'state.json'
            path.write_text(json.dumps({'state': {'owned_positions': {'x': 1}}}), encoding='utf-8')
            self.assertEqual(load_state(path), {'owned_positions': {'x': 1}})
            path.write_text(json.dumps({'owned_positions': {'x': 2}}), encoding='utf-8')
            self.assertEqual(load_state(path), {'owned_positions': {'x': 2}})

    def test_close_history_uses_exact_plan_entry_cid(self):
        key = 'XUSDT:180000:NEW'
        signal = dict(positions={}, recent_trades=[dict(symbol='XUSDT', strategy_leg='NEW',
            entry_bar_open_ms=180000, entry_price=1., quantity=2., exit_bar_open_ms=360000,
            exit_price=.75, exit_reason='STOP_ENTRY_BAR', net_pnl=-.5)])
        trade = dict(owned_positions={}, tracked_orders={},
            dual_entry_outcomes={key:dict(cid='entry-current', status='FILLED')},
            dual_close_history={
                'close-current':dict(symbol='XUSDT', strategy_leg='NEW',
                    entry_client_order_id='entry-current', reason='stop', terminal_status='FILLED'),
                'close-other-bar':dict(symbol='XUSDT', strategy_leg='NEW',
                    entry_client_order_id='entry-other', reason='take_profit', terminal_status='FILLED'),
            })
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            compare(signal, trade, ['XUSDT'])
        rows = [json.loads(line) for line in output.getvalue().splitlines()
                if line.startswith('{') and 'trade_exact_close_history' in line]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['trade_close_match'], 'exact_entry_cid')
        self.assertEqual([row['entry_client_order_id'] for row in rows[0]['trade_exact_close_history']],
                         ['entry-current'])

    def test_close_history_without_entry_outcome_is_not_guessed_by_symbol_and_leg(self):
        signal = dict(positions={}, recent_trades=[dict(symbol='XUSDT', strategy_leg='NEW',
            entry_bar_open_ms=180000, entry_price=1., quantity=2., exit_bar_open_ms=360000,
            exit_price=.75, exit_reason='STOP_ENTRY_BAR', net_pnl=-.5)])
        trade = dict(owned_positions={}, tracked_orders={}, dual_entry_outcomes={},
            dual_close_history={'close-other':dict(symbol='XUSDT', strategy_leg='NEW',
                entry_client_order_id='entry-other', reason='take_profit', terminal_status='FILLED')})
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            compare(signal, trade, ['XUSDT'])
        row = json.loads(next(line for line in output.getvalue().splitlines()
                              if line.startswith('{') and 'trade_exact_close_history' in line))
        self.assertEqual(row['trade_close_match'], 'no_matching_entry_cid')
        self.assertEqual(row['trade_exact_close_history'], [])


if __name__ == '__main__':
    unittest.main()
