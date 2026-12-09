"""Real Dual owner + network scheduler, with no exchange or wall-clock sleeps."""
import threading
import time
import unittest
from unittest.mock import Mock, patch

from tests import test_dual_trade as fixtures
from v9711_live.execution.nonblocking_io import NetworkIO


class DualCancelPacingTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade
        self.h.publish(symbols=('N0USDT','N1USDT','N2USDT'))
        for symbol in ('N0USDT','N1USDT','N2USDT'):self.h.event(symbol)
        self.h.case.now += 15
        self.clock = [100.]
        self.io = NetworkIO(workers=3,cancel_clock=lambda:self.clock[0])
        self.trade._network_io = self.trade.client.network_io = self.io
        self.release = threading.Event()
        self.addCleanup(self.release.set)
        self.calls = []

    def cid(self, symbol):
        return next(cid for cid,row in self.trade.tracked.items()
                    if row['symbol']==symbol and row['strategy_leg']=='NEW')

    def until(self, predicate):
        deadline = time.perf_counter()+2
        while time.perf_counter()<deadline:
            self.trade._drain_network()
            if predicate():return
            threading.Event().wait(.001)
        self.fail('network scheduler did not reach expected state')

    def wake(self):
        with self.io._condition:self.io._condition.notify_all()

    def cancel_broker(self, first=None, *, fail_first=False):
        def cancel(**kw):
            cid = kw['client_order_id']
            self.calls.append((cid,self.clock[0]))
            if cid==first:
                if not self.release.wait(2):raise TimeoutError('test cancel was not released')
                if fail_first:raise TimeoutError('lost cancel reply')
            return self.h.cancel(**kw)
        self.trade.client.cancel = Mock(side_effect=cancel)

    def test_serial_interval_starts_after_response_and_other_lanes_continue(self):
        first, second = self.cid('N0USDT'), self.cid('N1USDT')
        self.cancel_broker(first)
        self.trade._cancel_entry(first,'dual_plan_withdrawn')
        self.until(lambda:len(self.calls)==1)
        self.trade._cancel_entry(second,'dual_plan_withdrawn')
        independent = threading.Event()
        self.io.submit(('close','OTHERUSDT','offline-close'),independent.set,priority=0)
        self.assertTrue(independent.wait(1),'paced cancel blocked an unrelated close')
        self.clock[0] = 110.
        self.wake()
        self.assertEqual(len(self.calls),1)  # First request has not returned.
        self.release.set()
        self.until(lambda:not self.io.contains(('cancel','N0USDT',first)))
        self.assertEqual(self.io._entry_cancel_after,111.5)
        self.clock[0] = 111.499
        self.wake()
        self.assertEqual(len(self.calls),1)
        self.clock[0] = 111.5
        self.wake()
        self.until(lambda:len(self.calls)==2 and second not in self.trade.tracked)
        self.assertEqual(self.calls,[(first,100.),(second,111.5)])

    def test_failed_request_also_starts_interval_after_return(self):
        first, second = self.cid('N0USDT'), self.cid('N1USDT')
        self.cancel_broker(first,fail_first=True)
        self.trade._cancel_entry(first,'dual_plan_withdrawn')
        self.until(lambda:len(self.calls)==1)
        self.trade._cancel_entry(second,'dual_plan_withdrawn')
        self.clock[0] = 105.
        self.release.set()
        self.until(lambda:not self.io.contains(('cancel','N0USDT',first)))
        self.assertIn(first,self.trade.tracked)  # No invented terminal evidence.
        self.assertEqual(self.io._entry_cancel_after,106.5)
        self.assertEqual(len(self.calls),1)
        self.clock[0] = 106.5
        self.wake()
        self.until(lambda:second not in self.trade.tracked)
        self.assertEqual(self.calls[-1],(second,106.5))

    def test_collected_cancels_use_nearest_price_first(self):
        self.cancel_broker()
        first, second = self.cid('N0USDT'), self.cid('N1USDT')
        self.h.event('N0USDT',price=1.015)
        self.h.event('N1USDT',price=1.001)
        with self.trade.entry_cancel_plan():
            self.trade._cancel_entry(first,'dual_plan_withdrawn')
            self.trade._cancel_entry(second,'dual_plan_withdrawn')
            self.assertFalse(self.calls)
        self.until(lambda:len(self.calls)==1)
        self.assertEqual(self.calls[0][0],second)
        queued = self.io.health()['entry_cancel_pacing']['queued']
        self.assertEqual([row['client_order_id'] for row in queued],[first])

    def test_risk_upgrades_queued_cancel_without_waiting_for_active_cancel(self):
        first, second = self.cid('N0USDT'), self.cid('N1USDT')
        self.cancel_broker(first)
        self.trade._cancel_entry(first,'dual_plan_withdrawn')
        self.until(lambda:len(self.calls)==1)
        self.trade._cancel_entry(second,'dual_plan_withdrawn')
        self.trade._cancel_entry(second,'position_cap_reached')
        self.until(lambda:second not in self.trade.tracked)
        self.assertFalse(self.release.is_set())
        self.assertEqual([cid for cid,_ in self.calls],[first,second])
        self.release.set()
        self.until(lambda:first not in self.trade.tracked)

    def test_bar_expiry_upgrades_queued_cancel_during_quiet_period(self):
        self.cancel_broker()
        cid = self.cid('N0USDT')
        second = self.cid('N1USDT')
        self.io._entry_cancel_after = self.clock[0]+60
        self.trade._cancel_entry(cid,'dual_plan_withdrawn')
        self.assertEqual(len(self.io.health()['entry_cancel_pacing']['queued']),1)
        self.h.case.now = self.h.case.bar/1000+180
        self.trade._cancel_entry(cid,'order_bar_expired')
        self.assertEqual(self.io._entry_cancel_after,160.)
        self.clock[0] = 160.
        self.wake()
        self.until(lambda:cid not in self.trade.tracked)
        self.assertEqual(self.calls,[(cid,160.)])
        self.trade._cancel_entry(second,'order_bar_expired')
        self.until(lambda:len(self.calls)==1)
        self.clock[0] = 161.499
        self.wake()
        self.assertEqual(len(self.calls),1)
        self.clock[0] = 161.5
        self.wake()
        self.until(lambda:second not in self.trade.tracked)
        self.assertEqual(self.calls,[(cid,160.),(second,161.5)])

    def test_due_bar_maintenance_marks_batch_but_sends_only_one_cancel(self):
        self.cancel_broker()
        self.h.case.now = self.h.case.bar/1000+180
        self.trade.step(now=self.h.case.now)
        rows = [row for row in self.trade.tracked.values() if not row.get('signal_follow')]
        self.assertGreaterEqual(len(rows), 4)
        self.assertTrue(all(row.get('cancel_requested') for row in rows))
        self.until(lambda:len(self.calls)==1)
        self.assertEqual(len(self.calls),1)
        active = self.io.health()['entry_cancel_pacing']['active']
        queued = self.io.health()['entry_cancel_pacing']['queued']
        self.assertLessEqual(len(active),1)
        self.assertGreaterEqual(len(queued)+len(active),len(rows)-1)
        self.assertTrue(all(self.trade.ledger.owns_client(item['client_order_id']) for item in queued))
        for n in range(2, len(rows)+1):
            self.until(lambda:len(self.trade.tracked)==len(rows)-(n-1))
            self.clock[0] += 1.5
            self.wake()
            self.until(lambda:len(self.calls)==n)
        self.until(lambda:not self.trade.tracked)
        self.assertEqual([stamp for _,stamp in self.calls], [100.+1.5*i for i in range(len(rows))])

    def test_fill_prunes_unsent_cancel_without_consuming_interval(self):
        self.cancel_broker()
        cid = self.cid('N0USDT')
        self.io._entry_cancel_after = self.clock[0]+60
        self.trade._cancel_entry(cid,'dual_plan_withdrawn')
        self.h.fill('NEW')
        self.until(lambda:not self.io.contains(('cancel','N0USDT',cid)))
        self.assertFalse(self.calls)
        self.assertIn(cid,self.trade.positions)
        self.assertEqual(self.io._entry_cancel_after,160.)

    def test_upgrading_running_cancel_does_not_send_duplicate(self):
        cid = self.cid('N0USDT')
        self.cancel_broker(cid)
        self.trade._cancel_entry(cid,'dual_plan_withdrawn')
        self.until(lambda:len(self.calls)==1)
        self.trade._cancel_entry(cid,'position_cap_reached')
        self.assertEqual(len(self.calls),1)
        self.release.set()
        self.until(lambda:cid not in self.trade.tracked)
        self.assertEqual(len(self.calls),1)

    def test_synchronous_fallback_uses_owner_timer_without_sleep(self):
        self.io.shutdown()
        self.trade._network_io = self.trade.client.network_io = None
        self.cancel_broker()
        first, second = self.cid('N0USDT'), self.cid('N1USDT')
        with patch('time.monotonic',side_effect=lambda:self.clock[0]):
            self.trade._cancel_entry(first,'dual_plan_withdrawn')
            self.trade._cancel_entry(second,'dual_plan_withdrawn')
            self.assertEqual(len(self.calls),1)
            self.assertAlmostEqual(self.trade._next_exit_wake_delay(now=self.h.case.now),1.5)
            self.clock[0] = 101.5
            self.trade._cancel_entry(second,'dual_plan_withdrawn')
        self.assertEqual(self.calls,[(first,100.),(second,101.5)])


if __name__=='__main__':unittest.main()
