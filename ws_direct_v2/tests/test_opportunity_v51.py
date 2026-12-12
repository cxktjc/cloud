from copy import deepcopy
import unittest

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.execution.terminal import entry_timing_lines


class WakeTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.t = self.h.trade
        self.m = self.t.market
        self.b = self.m.entry_opportunities
        self.now = self.h.case.now
        self.t._load_dual_signal(self.now)
        self.s = 'N0USDT'

    def put(self, value):
        self.m.update(self.s, str(value), int(self.now*1000))

    def test_lower_price_replaces_first_and_small_changes_coalesce(self):
        self.put(1.018)
        first = self.b.claim(self.now)
        self.b.finish(first, retry_at=self.now+.25)
        self.put(1.0179)
        self.assertIsNone(self.b.claim(self.now))
        self.put(1.0174)
        claim = self.b.claim(self.now)
        self.assertEqual(self.m.opportunity_quote(claim)[0]['selected'], 1.0174)
        self.assertEqual(self.b.evidence(self.s)['first_range_price'], 1.018)
        self.b.finish(claim, retry_at=self.now+.25)
        for _ in range(100):
            self.put(1.0174)
        self.assertIsNone(self.b.claim(self.now))
        self.put(.9999)
        self.assertTrue(self.b.claim(self.now))

    def test_inflight_improvement_survives_and_cannot_override_pending(self):
        self.put(1.018)
        old = self.b.claim(self.now)
        self.put(1.01)
        self.b.finish(old)
        key = next(iter(old.policy.keys))
        self.b.sync_owners({key: 'pending'})
        self.put(.99)
        self.assertIsNone(self.b.claim(self.now))
        self.b.sync_owners({})
        self.assertEqual(self.m.opportunity_quote(self.b.claim(self.now))[0]['selected'], .99)

    def test_release_wakes_without_next_frame(self):
        self.b.sync_owners({}, state=(2, 0, False, (('other', False, False),)))
        self.put(1.018)
        self.b.finish(self.b.claim(self.now), retry_at=self.now+.25)
        self.b.sync_owners({}, state=(2, 0, False, (('other', True, False),)))
        self.assertIsNone(self.b.claim(self.now))
        self.b.sync_owners({}, state=(2, 0, False, (('other', True, True),)))
        self.assertIsNotNone(self.b.claim(self.now))

    def opening(self):
        rows = deepcopy(self.t._dual_templates)
        for row in rows[self.s].values():
            row['order_bar_open_ms'] -= cfg.BAR_MS
            row['plan_key'] += '-previous'
        self.b.publish(rows, 'dual-test', True)
        self.put(1.01)
        self.assertFalse(self.b.pending_hint)
        self.b.publish(self.t._dual_templates, 'dual-test', True)
        self.assertTrue(self.b.opening_pending)

    def test_opening_uses_only_still_live_current_bar_quote(self):
        self.opening()
        self.t._service_entry_opportunities(budget_seconds=.1)
        self.assertEqual(len(self.h.batches), 1)

    def test_opening_rebound_does_not_replay_old_low(self):
        self.opening()
        self.put(1.2)
        self.t._service_entry_opportunities(budget_seconds=.1)
        self.assertFalse(self.h.batches)

    def test_opening_hint_loses_authority_after_reconnect(self):
        self.opening()
        self.m.source_epochs[1] += 1
        self.t._service_entry_opportunities(budget_seconds=.1)
        self.assertFalse(self.h.batches)

    def test_first_touch_wakes_even_on_sub_threshold_drop(self):
        self.put(1.0001)
        first = self.b.claim(self.now)
        self.b.finish(first, retry_at=self.now+.25)
        self.put(1.)
        quote, _ = self.m.opportunity_quote(self.b.claim(self.now))
        self.assertTrue(quote['opportunity_evidence']['kind'].startswith('touch'))

    def test_monotonic_drift_is_bounded(self):
        self.put(1.018)
        claims = 0
        for i in range(1, 1001):
            claim = self.b.claim(self.now)
            if claim:
                claims += 1
                self.b.finish(claim, retry_at=self.now+.25)
            self.put(1.018-i*.00001)
        self.assertLessEqual(claims, 21)
        self.assertGreater(claims, 15)
        self.assertLessEqual(len(self.b._heap), 34)
        self.assertAlmostEqual(self.b.evidence(self.s)['range_low'], 1.008)
        self.assertEqual(len(self.b._records), 1)

    def test_reject_watermark_does_not_mask_higher_qualifying_price(self):
        self.put(1.005)
        self.m.reject_entry_quotes(self.s)
        self.put(1.012)
        self.put(1.09)
        self.assertEqual(self.t._service_entry_opportunities(budget_seconds=.1), 1)
        self.assertEqual(len(self.h.batches), 1)

    def test_refresh_before_rejection_callback_survives(self):
        self.put(1.005)
        seq = self.m.latest_ingress[self.s].receive_seq
        self.put(1.012)
        self.m.reject_entry_quotes(self.s, {'tick': seq})
        self.put(1.09)
        self.t._service_entry_opportunities(budget_seconds=.1)
        self.assertEqual(len(self.h.batches), 1)

    def test_first_entry_survives_invalidation_and_bar_roll_without_registration(self):
        self.put(1.04)
        self.put(1.013)
        self.b.reviewed(self.s)
        self.b.blocked(self.s, 'slot_limit')
        self.b.invalidate('tick', 1)
        self.put(1.002)
        current = self.b.evidence(self.s)
        self.assertEqual(current['previous_range_price'], 1.04)
        self.assertAlmostEqual(current['range_jump'], 1.013/1.04-1)
        self.assertEqual(current['first_range_price'], 1.013)
        self.assertEqual(current['range_low'], 1.002)
        rows = deepcopy(self.t._dual_templates)
        for row in rows[self.s].values():
            row['order_bar_open_ms'] += cfg.BAR_MS
            row['plan_key'] += '-next'
        self.b.publish(rows, 'dual-test', True)
        self.assertFalse(self.b.evidence(self.s))
        entry = dict(symbol=self.s, strategy_leg='NEW', entry_bar_open_ms=self.h.case.bar,
                     signal_session_id='dual-test', position_id='')
        trace = self.t.session_entries.timings.attempts_for(entry)['range_evidence']
        self.assertEqual(trace['first_range_price'], 1.013)
        self.assertEqual(trace['first_range_block'], 'slot_limit')
        self.assertTrue(trace['first_review_ms'])
        entry['signal_session_id'] = 'different'
        self.assertNotIn('range_evidence', self.t.session_entries.timings.attempts_for(entry))

    def test_late_trade_arrival_compared_by_exchange_time(self):
        stamp = int(self.now*1000)
        self.put(1.018)
        def ack(wires):
            return [dict(r, updateTime=stamp+10) for r in self.h.batch(wires)]
        self.t.client._post_batch_orders.side_effect = ack
        self.t._service_entry_opportunities(budget_seconds=.1)
        self.m.update(self.s, '.998', stamp, event_time_ms=stamp+7)
        for cid in list(self.t.tracked):
            self.t._entry_result(cid, dict(self.h.orders[cid], status='CANCELED', updateTime=stamp+500))
            detail = self.t.session_entries.timings.order(cid)
            self.assertEqual(detail['exchange_new_update_ms'], stamp+10)
            self.assertNotIn('exchange_created_ms', detail)
            low = detail['execution_minima'][0]
            self.assertEqual((low['exchange_ms'], low['event_ms']), (stamp, stamp+7))
            self.assertIn('-10ms', ' '.join(entry_timing_lines(detail)))

    def test_full_queue_rejection_and_rebound_still_reach_owner(self):
        self.m.events.maxsize = 1
        self.put(1.005)
        self.assertTrue(self.m.events.full())
        self.m.reject_entry_quotes(self.s)
        self.put(1.012)
        self.put(1.09)
        self.assertTrue(self.m.events.full())
        self.t._service_entry_opportunities(budget_seconds=.1)
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(len(self.h.batches[0]), 2)

    def test_rejection_without_new_quote_cannot_send(self):
        self.put(1.005)
        self.m.reject_entry_quotes(self.s)
        self.assertFalse(self.b.pending_hint)
        self.t._service_entry_opportunities(budget_seconds=.1)
        self.assertFalse(self.h.batches)

    def test_bounds_and_panel(self):
        self.put(1.018)
        self.b.blocked(self.s, 'position_slots_full')
        self.t._service_entry_opportunities(budget_seconds=.1)
        self.assertEqual(len(self.b.watch[self.s]), 2)
        self.put(.998)
        self.m.update_book(self.s, '.997', '2', int(self.now*1000), 1, ask='1.004')
        self.m.update_book(self.s, '.997', '2', int(self.now*1000), 2, ask='.999')
        for cid in list(self.t.tracked):
            self.t._entry_result(cid, dict(self.h.orders[cid], status='CANCELED'))
            detail = self.t.session_entries.timings.order(cid)
            self.assertEqual(detail['first_range_block'], 'position_slots_full')
            self.assertEqual({x['price'] for x in detail['execution_minima']}, {.998, .999})
            self.assertIn('0.999', ' '.join(entry_timing_lines(detail)))
        self.assertFalse(self.b.watch)
