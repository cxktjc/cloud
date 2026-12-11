"""Owner fairness and retained-evidence timing; all exchange calls are mocked."""
import time
import threading
import unittest
from unittest.mock import patch

from tests import test_dual_trade as fixtures
from v9711_live.execution.nonblocking_io import NetworkIO


class OpportunitySchedulingTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade
        self.market = self.trade.market
        self.h.publish(symbols=tuple(self.market.symbols))
        self.trade._load_dual_signal(self.h.case.now)
        self.box = self.market.entry_opportunities

    def put(self, symbol='N8USDT', price=1.018):
        self.market.update(symbol, str(price), int(self.h.case.now*1000))

    def service(self):
        return self.trade._service_entry_opportunities(limit=8, budget_seconds=.1)

    def backlog(self):
        for i in range(8):
            self.h.event(f'N{i}USDT', 1.018)
        self.h.event('N8USDT', 1.01)
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 8)
        self.assertTrue(self.trade.dual_book.rotation_backlog_groups())

    def test_slow_opportunity_turn_cannot_starve_ordinary_queue(self):
        self.put('N0USDT', 1.3)
        def slow(**kwargs):
            deadline = time.perf_counter()+.003
            while time.perf_counter() < deadline:
                pass
            return 1
        with patch.object(self.trade, '_service_entry_opportunities', side_effect=slow):
            self.assertEqual(self.trade._service_pending_quotes(limit=2, budget_seconds=.001), 2)
        self.assertTrue(self.market.events.empty())

    def test_opportunity_does_not_inherit_another_events_decision_clock(self):
        self.put()
        outer = {'_decision_ns': time.monotonic_ns()-2_800_000_000,
                 'decision_epoch_ms': (self.h.case.now-2.8)*1000}
        self.trade._event_stage_timing_context = outer
        before = time.monotonic_ns()
        self.service()
        self.assertIs(self.trade._event_stage_timing_context, outer)
        self.assertTrue(self.trade.tracked)
        for cid in self.trade.tracked:
            self.assertGreaterEqual(self.trade.session_entries.timings._rows[cid]['_decision_ns'], before)

    def test_retained_wait_is_not_charged_as_unserviced_queue_time(self):
        self.put()
        frame = self.market.latest_ingress['N8USDT']
        first_ns = frame.received_ns+1_000_000
        with patch('time.monotonic_ns', return_value=first_ns):
            first = self.box.claim(self.h.case.now)
        self.box.finish(first, retry_at=self.h.case.now+.25)
        self.h.case.now += 2.8
        with patch('time.monotonic_ns', return_value=first_ns+2_800_000_000):
            self.service()
        self.assertTrue(self.trade.tracked)
        for cid in self.trade.tracked:
            timing = self.trade.session_entries.timings.order(cid)
            delays = timing['latencies_ms']
            self.assertEqual(delays['queue_wait'], 1.)
            self.assertEqual(delays['opportunity_retained_wait'], 2800.)
            self.assertGreaterEqual(delays['quote_to_send'], 2801.)
            self.assertEqual(timing['opportunity_attempts'], 2)
            self.assertEqual(delays['dequeued_to_decision'], 0.)
        summary = self.trade.session_entries.timings.summary()
        self.assertEqual(summary['stages']['queue_wait']['max_ms'], 1.)
        self.assertEqual(summary['stages']['opportunity_retained_wait']['max_ms'], 2800.)
        self.assertGreaterEqual(summary['max_ms'], 2801.)

    def test_full_rotation_backlog_keeps_proofs_without_polling_every_candidate(self):
        self.backlog()
        self.put('AUSDT', .99)
        self.put('BUSDT', .99)
        full = {(f'OLD{i}', self.h.case.bar) for i in range(8)}
        with patch.object(self.trade.dual_book, 'rotation_backlog_groups', return_value=full), \
             patch.object(self.trade, '_admit_symbol', wraps=self.trade._admit_symbol) as admit:
            for _ in range(8):
                self.service()
                self.h.case.now += .26
            self.assertEqual(admit.call_count, 0)
        self.assertEqual(self.box.pending_hint, 2)
        # Exact terminal evidence, not a timeout or an assumed cancellation,
        # releases the backlog and must wake the original saved opportunity.
        victims = [cid for cid, row in self.trade.tracked.items() if row.get('rotation_retiring')]
        for cid in victims:
            self.trade._entry_result(cid, dict(self.h.orders[cid], status='CANCELED'))
        self.assertLessEqual(self.box.next_due(), self.h.case.now)
        self.service()
        self.assertTrue(any(r['symbol']=='AUSDT' for r in self.trade.tracked.values()))

    def test_repeated_stage_validation_checks_each_physical_frame_only_once(self):
        self.put(price=.99)
        claim = self.box.claim(self.h.case.now)
        with patch.object(self.market, 'opportunity_evidence_valid',
                          wraps=self.market.opportunity_evidence_valid) as valid:
            quote, event = self.market.opportunity_quote(claim)
        self.assertEqual(valid.call_count, 1)
        self.assertEqual(quote['selected'], .99)
        self.assertTrue(quote['opportunity_evidence']['kind'].startswith('touch'))

    def test_zero_budget_and_zero_limit_do_not_claim_or_dequeue(self):
        self.put()
        for kwargs in ({'limit': 0}, {'budget_seconds': 0}):
            self.assertEqual(self.trade._service_pending_quotes(**kwargs), 0)
            self.assertEqual(self.trade._service_entry_opportunities(**kwargs), 0)
        self.assertEqual(self.box.claimed, 0)
        self.assertTrue(self.market.events.qsize())

    def test_nested_opportunity_turn_is_not_reentrant(self):
        self.put()
        original = self.trade._admit_symbol
        def admit(*args, **kwargs):
            self.assertEqual(self.service(), 0)
            return original(*args, **kwargs)
        with patch.object(self.trade, '_admit_symbol', side_effect=admit):
            self.assertEqual(self.service(), 1)
        self.assertEqual(len(self.h.batches), 1)

    def test_new_touch_gets_its_own_first_owner_clock(self):
        self.put()
        first = self.box.claim(self.h.case.now)
        self.box.finish(first, retry_at=self.h.case.now+10)
        self.put(price=.99)
        touch = self.market.latest_ingress['N8USDT']
        stamp = touch.received_ns+2_000_000
        with patch('time.monotonic_ns', return_value=stamp):
            second = self.box.claim(self.h.case.now)
        quote, _ = self.market.opportunity_quote(second)
        self.assertEqual(quote['timing']['_opportunity_first_owner_ns'], stamp)
        self.assertEqual(quote['timing']['opportunity_attempts'], 2)

    def test_retiring_cancel_goes_first_but_keeps_serial_response_interval(self):
        for i in range(2):
            self.h.event(f'N{i}USDT', 1.018)
        self.h.case.now += 15
        clock, calls = [100.], []
        io = NetworkIO(workers=3, cancel_clock=lambda: clock[0])
        self.trade._network_io = self.trade.client.network_io = io
        original = self.h.cancel
        def cancel(**kwargs):
            calls.append((kwargs['client_order_id'], clock[0]))
            return original(**kwargs)
        self.trade.client.cancel.side_effect = cancel
        normal = next(cid for cid,r in self.trade.tracked.items()
                      if r['symbol']=='N0USDT' and r['strategy_leg']=='NEW')
        retiring = next(cid for cid,r in self.trade.tracked.items()
                        if r['symbol']=='N1USDT' and r['strategy_leg']=='NEW')
        self.trade.tracked[retiring]['rotation_retiring'] = True
        # An ordinary cancel closer to price must not starve the farther victim.
        self.put('N0USDT', 1.001)
        self.put('N1USDT', 1.018)
        with self.trade.entry_cancel_plan():
            self.trade._cancel_entry(normal, 'dual_plan_withdrawn')
            self.trade._cancel_entry(retiring, 'replaced_by_closer')
        def until(predicate):
            deadline = time.perf_counter()+2
            while time.perf_counter() < deadline:
                self.trade._drain_network()
                if predicate():
                    return
                threading.Event().wait(.001)
            self.fail('offline cancel scheduler did not reach expected state')
        until(lambda: retiring not in self.trade.tracked)
        self.assertEqual(calls, [(retiring, 100.)])
        self.assertEqual(io._entry_cancel_after, 101.5)
        clock[0] = 101.499
        with io._condition:
            self.assertIsNone(io._next_entry_cancel())
        clock[0] = 101.5
        with io._condition:
            io._condition.notify_all()
        until(lambda: normal not in self.trade.tracked)
        self.assertEqual(calls, [(retiring, 100.), (normal, 101.5)])

    def test_legacy_touch_retry_does_not_duplicate_mailbox_work(self):
        self.backlog()
        self.put('AUSDT', .99)
        self.trade._dual_touch_events['AUSDT'] = self.market.latest_ingress['AUSDT']
        with patch.object(self.trade, '_admit_symbol', wraps=self.trade._admit_symbol) as admit:
            self.trade._retry_dual_touches(self.h.case.now)
            self.assertEqual(admit.call_count, 0)
        self.assertTrue(self.box.contains('AUSDT'))

    def test_invalid_cheapest_frame_falls_back_to_valid_other_source(self):
        self.put(price=.99)
        self.market.book.group_connected(1)
        self.market.update_book('N8USDT', '.995', '2', int(self.h.case.now*1000), 1)
        self.market.source_epochs[1] += 1  # Revoke only the first proof's authority.
        claim = self.box.claim(self.h.case.now)
        with patch.object(self.market, 'opportunity_evidence_valid',
                          wraps=self.market.opportunity_evidence_valid) as valid:
            quote, _ = self.market.opportunity_quote(claim)
        self.assertEqual(valid.call_count, 2)
        self.assertEqual(quote['selected'], .995)
        self.assertEqual(quote['opportunity_evidence']['source'], 'bid0')

    def test_first_owner_metadata_is_bounded_across_source_churn(self):
        self.market.book.group_connected(1)
        for seq in range(1, 151):
            self.put(price=.99)
            self.market.update_book('N8USDT', '.995', '2', int(self.h.case.now*1000), seq)
            claim = self.box.claim(self.h.case.now)
            self.box.finish(claim, retry_at=self.h.case.now+10)
            self.box.forget_source_symbol('tick', 'N8USDT')
            record = self.box._records['N8USDT']
            self.assertEqual(set(record['first_owner']), set(record['proofs']))
            self.assertLessEqual(len(record['first_owner']), 4)
            self.assertLessEqual(len(self.box._heap), 34)

    def test_retiring_priority_does_not_shorten_minimum_resting_age(self):
        self.h.event('N0USDT', 1.018)
        cid = next(iter(self.trade.tracked))
        self.trade.tracked[cid]['rotation_retiring'] = True
        self.trade._cancel_entry(cid, 'replaced_by_closer')
        self.trade.client.cancel.assert_not_called()
        self.h.case.now += 14.999
        self.trade._cancel_entry(cid, 'replaced_by_closer')
        self.trade.client.cancel.assert_not_called()
        self.h.case.now += .001
        self.trade._cancel_entry(cid, 'replaced_by_closer')
        self.trade.client.cancel.assert_called_once()

    def test_expiring_slot_locks_wake_even_if_exact_owner_map_is_unchanged(self):
        self.trade.ledger.state['dual_slot_locks'] = {
            f'closed-{i}': self.h.case.now+1 for i in range(4)}
        self.trade._publish_entry_gate()
        self.put(price=.99)
        self.service()
        self.assertEqual(self.box.next_due(), float('inf'))
        self.assertFalse(self.h.batches)
        owners = dict(self.box._owners)
        self.h.case.now += 1.001
        self.trade._publish_entry_gate()
        self.assertEqual(self.box._owners, owners)
        self.assertLessEqual(self.box.next_due(), self.h.case.now)
        self.service()
        self.assertEqual(len(self.h.batches), 1)


if __name__ == '__main__':
    unittest.main()
