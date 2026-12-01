"""Live-mode owner timers, exact ACK age and immediate deadline/risk cancels."""
from copy import deepcopy
from unittest.mock import Mock
import unittest

from tests import test_dual_trade as fixtures
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.dual_gate import check_dual_gate
from v9711_live.execution.submit_errors import EntrySendGateRejection


class DualMinRestTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade
        self.h.event()
        self.cid = next(cid for cid, row in self.trade.tracked.items() if row['strategy_leg']=='NEW')

    def test_withdrawal_waits_for_ack_age_and_owner_timer_sends_without_new_quote(self):
        row = self.trade.tracked[self.cid]
        row['placed_at_epoch'] = self.h.case.now-60  # Registration age does not shorten ACK age.
        self.trade._cancel_entry(self.cid, 'dual_plan_withdrawn')
        self.trade.client.cancel.assert_not_called()
        self.assertAlmostEqual(self.trade._next_exit_wake_delay(now=self.h.case.now), 15.)
        with self.assertRaises(EntrySendGateRejection):
            check_dual_gate(self.trade.client.entry_gate,row['symbol'],self.cid,
                           row['order_bar_open_ms'],now=self.h.case.now)
        self.h.case.now += 14.999
        self.trade.step(now=self.h.case.now)
        self.trade.client.cancel.assert_not_called()
        self.h.case.now += .001
        self.trade.step(now=self.h.case.now)
        self.assertNotIn(self.cid,self.trade.tracked)
        timing = self.trade.session_entries.timings.order(self.cid)
        self.assertAlmostEqual(timing['cancel_send_epoch_ms']-timing['owner_ack_epoch_ms'],15000.)

    def test_waiting_cancel_uses_no_network_worker(self):
        io = Mock()
        io.contains.return_value = False
        self.trade._network_io = io
        self.addCleanup(setattr,self.trade,'_network_io',None)
        self.trade._cancel_entry(self.cid,'dual_signal_invalid')
        io.submit.assert_not_called()
        self.trade.client.cancel.assert_not_called()
        self.assertNotIn(self.cid, self.trade.client.entry_gate['allowed'])

    def test_risk_overrides_already_deferred_cancel_and_retains_first_reason(self):
        self.trade._cancel_entry(self.cid,'dual_plan_withdrawn')
        self.h.case.now += 1
        self.trade._cancel_entry(self.cid,'position_cap_reached')
        self.assertNotIn(self.cid,self.trade.tracked)
        timing = self.trade.session_entries.timings.order(self.cid)
        self.assertEqual(timing['cancel_reason'],'dual_plan_withdrawn')
        self.assertEqual(timing['cancel_override_reason'],'position_cap_reached')
        self.assertEqual(timing['cancel_send_epoch_ms'],self.h.case.now*1000)
        attempts = self.trade.session_entries.timings.attempts_for(dict(symbol='N0USDT',
            entry_bar_open_ms=self.h.case.bar,signal_session_id='dual-test',position_id='',strategy_leg='NEW'))
        self.assertEqual(attempts['ordinary']['latest_end_reason'],'position_cap_reached')

    def test_gross_cap_cancels_before_fifteen_seconds(self):
        self.trade._cancel_entry(self.cid,'actual_gross_cap_reached')
        self.assertNotIn(self.cid,self.trade.tracked)
        self.trade.client.cancel.assert_called_once()

    def test_bar_boundary_overrides_deferred_cancel(self):
        self.h.case.now = self.h.case.bar/1000+179
        self.h.publish()
        # The existing order is old; simulate an ACK received in the final second.
        self.trade.tracked[self.cid]['entry_confirmed_at_epoch'] = self.h.case.now
        self.trade._cancel_entry(self.cid,'dual_plan_withdrawn')
        self.trade.client.cancel.assert_not_called()
        self.h.case.now += 1
        self.trade.step(now=self.h.case.now)
        self.assertNotIn(self.cid,self.trade.tracked)
        timing = self.trade.session_entries.timings.order(self.cid)
        self.assertEqual(timing['cancel_override_reason'],'order_bar_expired')

    def test_first_actual_ack_after_unknown_result_starts_full_rest_period(self):
        row = self.trade.tracked[self.cid]
        row.pop('entry_confirmed_at_epoch')
        row.pop('entry_ack_observed')
        self.trade._cancel_entry(self.cid,'dual_plan_withdrawn')
        self.h.case.now += 10
        self.trade._entry_result(self.cid,deepcopy(self.h.orders[self.cid]))
        self.assertEqual(row['entry_confirmed_at_epoch'],self.h.case.now)
        self.h.case.now += 5
        self.trade._cancel_entry(self.cid,'dual_plan_withdrawn')
        self.trade.client.cancel.assert_not_called()
        self.h.case.now += 10
        self.trade._cancel_entry(self.cid,'dual_plan_withdrawn')
        self.assertNotIn(self.cid,self.trade.tracked)

    def test_repeated_order_updates_do_not_restart_minimum_age(self):
        self.h.case.now += 10
        self.trade._entry_result(self.cid,deepcopy(self.h.orders[self.cid]))
        self.trade._cancel_entry(self.cid,'dual_plan_withdrawn')
        self.assertAlmostEqual(self.trade._next_exit_wake_delay(now=self.h.case.now),5.)

    def test_restart_preserves_confirmation_and_deferred_deadline(self):
        self.trade._cancel_entry(self.cid,'dual_plan_withdrawn')
        self.h.case.now += 10
        restored = DualTrade(enabled=False,nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        restored.market = self.trade.market
        restored.client.enabled, restored.client.dry_run = True,False
        restored.client.cancel = Mock(side_effect=self.h.cancel)
        restored._cancel_entry(self.cid,'dual_plan_withdrawn')
        restored.client.cancel.assert_not_called()
        self.h.case.now += 5
        restored._cancel_entry(self.cid,'dual_plan_withdrawn')
        restored.client.cancel.assert_called_once()
        self.assertNotIn(self.cid,restored.tracked)

    def test_fill_during_minimum_rest_is_accounted_without_later_cancel(self):
        self.trade._cancel_entry(self.cid,'dual_plan_withdrawn')
        self.h.fill('NEW')
        self.assertIn(self.cid,self.trade.positions)
        self.h.case.now += 15
        self.trade.step(now=self.h.case.now)
        self.trade.client.cancel.assert_not_called()
        self.assertIn(self.cid,self.trade.positions)

    def test_inflight_cancel_does_not_create_zero_delay_busy_loop(self):
        io = Mock()
        io.contains.return_value = True
        self.trade.tracked[self.cid].update(cancel_requested=True,cancel_not_before_epoch=self.h.case.now-1)
        self.trade._network_io = io
        self.addCleanup(setattr,self.trade,'_network_io',None)
        self.assertEqual(self.trade._next_exit_wake_delay(now=self.h.case.now),float('inf'))


if __name__=='__main__':unittest.main()
