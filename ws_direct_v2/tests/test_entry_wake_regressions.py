"""Regression coverage for first-bar wakes, diagnostic-only age and phase yields."""
from dataclasses import replace
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.ws_market import DualMarket


def hybrid(symbols, output):
    return DualMarket(symbols, output, book_source='relay',
        relay_options=dict(host='127.0.0.1', port=0, secret=b'offline-entry-regression-secret!!', shards=2))


class MarketCase(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.bar = int(time.time()*1000)//cfg.BAR_MS*cfg.BAR_MS
        self.now = self.bar/1000+30
        self.addCleanup(patch.stopall)
        patch('time.time', side_effect=lambda: self.now).start()
        self.market = hybrid(['XUSDT', 'YUSDT'], Path(root.name)/'prices.json')
        self.market.coalesce_equal_trades = True
        self.market.events.enable_ingress_screening()
        self.market.set_signal_subscriptions({'XUSDT', 'YUSDT'})
        self.policy(self.bar, 1.)
        self.ids = {}

    def policy(self, bar, limit):
        self.market.events.set_policy({s: dict(strategy_leg='BASE', limit_price=limit,
            order_bar_open_ms=bar, plan_key=f'{s}:{bar}') for s in self.market.symbols}, set(),
            {s: (bar,) for s in self.market.symbols}, {s: .0245 for s in self.market.symbols})

    def update(self, source='bid0', symbol='XUSDT', price='1.04', *, age=0):
        stamp = int((self.now-age)*1000)
        if source == 'tick':
            return self.market.update(symbol, price, stamp)
        key = source, symbol
        self.ids[key] = self.ids.get(key, 0)+1
        method = self.market.update_book if source == 'bid0' else self.market.update_direct_book
        return method(symbol, price, '2', stamp, self.ids[key])

    def drain(self, callback=None):
        seen = []
        def owner(tick):
            seen.append(tick)
            return callback(tick) if callback else False
        while not self.market.events.empty():
            tick = self.market.events.get_nowait()
            try:
                if tick is not None:
                    self.market.decide(tick, owner)
            finally:
                self.market.events.task_done()
        return seen

    def new_bar(self, limit=1.03):
        self.bar += cfg.BAR_MS
        self.now += cfg.BAR_MS/1000
        self.policy(self.bar, limit)


class FirstQuoteWakeTests(MarketCase):
    def test_first_equal_book_of_new_bar_reaches_owner_when_new_limit_qualifies(self):
        for source in ('bid0', 'bookTicker'):
            with self.subTest(source=source):
                self.update(source)
                self.drain()
                self.new_bar()
                self.assertTrue(self.market.events.empty())  # Do not invent a new receipt from cache.
                self.update(source)
                seen = self.drain()
                self.assertEqual([(t.symbol, t.source) for t in seen], [('XUSDT', source)])
                self.assertLess(self.market.admission_price('XUSDT')/1.03-1, .0245)
                self.assertNotIn('XUSDT', self.market.events._force_owner_pending)
                self.update(source)
                self.assertEqual(self.drain(), [])  # Normal equal-book dedupe resumes.
                # Return to a far plan for the next source's setup.
                self.new_bar(limit=1.)

    def test_first_equal_trade_bypasses_the_50ms_coalescing_window_once(self):
        self.update('tick')
        self.drain()
        self.new_bar()
        self.market._last_tick_wake['XUSDT'] = time.monotonic_ns()
        self.update('tick')
        self.assertEqual([t.source for t in self.drain()], ['tick'])
        self.update('tick')
        self.assertEqual(self.drain(), [])

    def test_force_wake_is_independent_for_each_symbol_and_not_rearmed_by_same_bar(self):
        for symbol in self.market.symbols:
            self.update(symbol=symbol)
        self.drain()
        self.new_bar()
        self.update(symbol='XUSDT')
        self.assertEqual([t.symbol for t in self.drain()], ['XUSDT'])
        self.assertIn('YUSDT', self.market.events._force_owner_pending)
        self.policy(self.bar, 1.03)
        self.update(symbol='XUSDT')
        self.assertEqual(self.drain(), [])
        self.update(symbol='YUSDT')
        self.assertEqual([t.symbol for t in self.drain()], ['YUSDT'])

    def test_duplicate_book_id_and_invalid_price_do_not_consume_force_wake(self):
        self.update()
        self.drain()
        self.new_bar()
        stamp = int(self.now*1000)
        self.assertFalse(self.market.update_book('XUSDT', '1.04', '2', stamp, 1))
        self.assertFalse(self.market.update_book('XUSDT', 'nan', '2', stamp, 2))
        self.assertIn('XUSDT', self.market.events._force_owner_pending)
        self.update()
        self.assertEqual(len(self.drain()), 1)

    def test_failed_enqueue_preserves_force_wake_for_the_next_valid_generation(self):
        self.update()
        self.drain()
        self.new_bar()
        self.market.events.maxsize = 1
        self.update(symbol='YUSDT', price='1.08')
        with self.assertRaises(BufferError):
            self.update()
        self.assertIn('XUSDT', self.market.events._force_owner_pending)
        self.drain()
        self.update()
        self.assertEqual([t.symbol for t in self.drain()], ['XUSDT'])

    def test_continued_equal_book_refreshes_do_not_turn_into_per_frame_owner_work(self):
        self.update()
        self.drain()
        self.new_bar()
        for _ in range(128):
            self.update()
        self.assertEqual(len(self.drain()), 1)
        self.assertGreaterEqual(self.market.book.counts['unchanged'], 127)


class DiagnosticOnlyAgeTests(MarketCase):
    def assert_all_entry_views(self, price=1.01):
        market = self.market
        self.assertEqual(market.admission_quote('XUSDT')['selected'], price)
        self.assertEqual(market.admission_price('XUSDT'), price)
        self.assertEqual(market.entry_price('XUSDT'), price)
        self.assertEqual(market.entry_prices({'XUSDT'})['XUSDT'], price)
        self.assertEqual(market.entry_prices()['XUSDT'], price)
        self.assertEqual(market.presentation_prices().views[2]['XUSDT'], price)
        self.assertEqual(market.send_quote('XUSDT')['selected'], price)

    def test_old_source_prices_remain_usable_on_all_three_feeds_and_bulk_views(self):
        for source, symbol, age in (('tick', 'XUSDT', .2), ('bid0', 'XUSDT', 2.),
                                    ('bookTicker', 'XUSDT', 18.)):
            with self.subTest(source=source, age=age):
                # Independent sources, no fresh fallback hides an age rejection.
                for feed in self.market.quote_feeds:
                    feed.latest_ingress.clear()
                    feed.processed.clear()
                self.update(source, symbol, '1.01', age=age)
                self.drain()
                self.assert_all_entry_views()

    def test_local_queue_residence_does_not_expire_ordinary_entry_evidence(self):
        for source in ('tick', 'bid0', 'bookTicker'):
            with self.subTest(source=source):
                for feed in self.market.quote_feeds:
                    feed.latest_ingress.clear()
                    feed.processed.clear()
                self.update(source, price='1.01')
                self.drain()
                feed = self.market.feed_for(source)
                old = feed.latest_ingress['XUSDT']
                delayed = replace(old, received_ns=old.received_ns-2_000_000_000)
                feed.latest_ingress['XUSDT'] = feed.processed['XUSDT'] = delayed
                self.assert_all_entry_views()

    def test_direct_book_mode_uses_the_same_no_age_gate_in_small_and_bulk_views(self):
        self.market = DualMarket(['XUSDT', 'YUSDT'], self.market.output, book_source='direct')
        self.policy(self.bar, 1.)
        for source in ('tick', 'bid0'):
            with self.subTest(source=source):
                for feed in self.market.quote_feeds:
                    feed.latest_ingress.clear()
                    feed.processed.clear()
                self.update(source, price='1.01', age=18.)
                self.drain()
                self.assert_all_entry_views()

    def test_age_reference_still_counts_diagnostics_without_blocking_admission(self):
        self.update('tick', price='1.01', age=18.)
        self.drain()
        self.assertEqual(self.market.counts['source_age_observed'], 1)
        self.assertEqual(self.market.admission_price('XUSDT'), 1.01)

    def test_rejection_watermark_still_requires_a_new_quote_even_if_age_is_ignored(self):
        self.update(price='1.01', age=18.)
        self.drain()
        self.market.reject_entry_quotes('XUSDT')
        self.assertIsNone(self.market.admission_price('XUSDT'))
        self.update(price='1.01', age=17.9)
        self.assertEqual(self.market.admission_price('XUSDT'), 1.01)
        self.assertEqual(len(self.drain()), 1)

    def test_disconnection_and_generation_change_still_revoke_old_positive_prices(self):
        self.update('tick', price='1.01', age=18.)
        self.drain()
        self.assert_all_entry_views()
        self.market.group_failed(1, 'offline test disconnect')
        self.assertIsNone(self.market.admission_price('XUSDT'))
        self.market.group_connected(1)
        self.assertIsNone(self.market.admission_price('XUSDT'))

    def test_retired_subscription_cannot_reuse_old_positive_evidence_after_resubscribe(self):
        self.update('tick', price='1.01', age=18.)
        self.drain()
        self.market.set_signal_subscriptions({'YUSDT'})
        self.market.set_signal_subscriptions({'XUSDT', 'YUSDT'})
        self.assertIsNone(self.market.admission_price('XUSDT'))

    def test_future_invalid_and_regressed_quotes_remain_rejected(self):
        self.assertFalse(self.update('tick', price='1.01', age=-6.))
        for price in ('0', '-1', 'nan', 'inf'):
            self.assertFalse(self.update('tick', price=price))
        self.assertTrue(self.update('tick', price='1.01', age=18.))
        self.drain()
        self.assertFalse(self.update('tick', price='1.001', age=19.))
        old = self.market.latest_ingress['XUSDT']
        future = replace(old, received_ns=time.monotonic_ns()+1_000_000_000)
        self.market.latest_ingress['XUSDT'] = self.market.processed['XUSDT'] = future
        self.assertIsNone(self.market.admission_price('XUSDT'))

    def test_old_bar_quote_does_not_become_current_bar_touch_proof(self):
        self.update('tick', price='.99')
        event = self.drain()[0]
        self.assertIsNotNone(self.market.touch_quote('XUSDT', event))
        self.new_bar()
        self.assertIsNone(self.market.touch_quote('XUSDT', event))
        self.assertNotIn('touch_evidence', self.market.admission_quote('XUSDT', event=event))


class TradeCase(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade
        self.market = self.trade.market = hybrid(self.h.case.symbols, cfg.PRICE_FILE)
        self.trade._load_dual_signal(self.h.case.now)
        self.market.coalesce_equal_trades = True
        self.market.events.enable_ingress_screening()

    def drain(self, callback):
        while not self.market.events.empty():
            event = self.market.events.get_nowait()
            try:
                if event is not None:
                    self.market.decide(event, callback)
            finally:
                self.market.events.task_done()


class EntryDispatchTests(TradeCase):
    def test_new_bar_equal_book_can_really_register_and_send_both_legs(self):
        self.market.update_book('N0USDT', '1.04', '2', int(self.h.case.now*1000), 1)
        self.drain(lambda _: False)
        self.h.case.now += 180
        self.h.case.bar += cfg.BAR_MS
        self.h.publish()
        for row in self.h.payload['candidate_templates']:
            row['limit_price'] = 1.03 if row['strategy_leg'] == 'NEW' else 1.025
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        self.trade._load_dual_signal(self.h.case.now)
        self.assertTrue(self.market.events.empty())
        self.market.update_book('N0USDT', '1.04', '2', int(self.h.case.now*1000), 2)
        self.drain(self.trade.on_tick)
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(len(self.h.batches[0]), 2)

    def test_aged_but_ordered_quote_can_really_register_and_send_both_legs(self):
        self.market.update('N0USDT', '1.01', int((self.h.case.now-.2)*1000))
        self.drain(self.trade.on_tick)
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(len(self.h.batches[0]), 2)


class MaintenancePhaseTests(TradeCase):
    def setUp(self):
        super().setUp()
        self.trade._maintenance_mark = time.perf_counter_ns()
        self.trade._maintenance_segments = {}
        self.addCleanup(setattr, self.trade, '_maintenance_mark', None)

    def put(self, price='1.0195'):
        self.market.update('N0USDT', price, int(self.h.case.now*1000))

    def test_each_phase_can_service_quotes_that_arrived_since_the_previous_phase(self):
        with patch.object(self.trade, 'on_tick', return_value=False) as owner:
            for price in ('1.0191', '1.0192', '1.0193', '1.0194'):
                self.put(price)
                self.trade._maintenance_admission_turn()
            self.assertEqual(owner.call_count, 4)
            self.assertTrue(self.market.events.empty())

    def test_empty_phases_do_not_poll_or_disable_later_useful_turns(self):
        with patch.object(self.trade, '_service_pending_quotes', wraps=self.trade._service_pending_quotes) as service:
            for _ in range(100):
                self.trade._maintenance_admission_turn()
            service.assert_not_called()
            self.put()
            self.trade._maintenance_admission_turn()
            self.assertEqual(service.call_count, 1)
            self.assertEqual(service.call_args.kwargs, dict(limit=32, budget_seconds=.001))
            self.assertTrue(self.market.events.empty())

    def test_phase_turn_does_not_recursively_reenter_quote_processing(self):
        self.put()
        with patch.object(self.trade, '_service_pending_quotes',
                          side_effect=lambda **kw: self.trade._maintenance_admission_turn()) as service:
            self.trade._maintenance_admission_turn()
            self.assertEqual(service.call_count, 1)
        self.assertFalse(self.trade._servicing_quotes)

    def test_exception_releases_guard_and_next_phase_can_retry(self):
        self.put()
        with patch.object(self.trade, '_service_pending_quotes', side_effect=RuntimeError('offline phase failure')):
            with self.assertRaisesRegex(RuntimeError, 'offline phase failure'):
                self.trade._maintenance_admission_turn()
        self.assertFalse(self.trade._servicing_quotes)
        with patch.object(self.trade, 'on_tick', return_value=False) as owner:
            self.trade._maintenance_admission_turn()
            self.assertEqual(owner.call_count, 1)

    def test_continuous_backlog_is_serviced_in_bounded_chunks_not_drained_in_one_turn(self):
        for i in range(100):
            self.put(str(1.019+i/100000))
        with patch.object(self.trade, 'on_tick', return_value=False) as owner:
            self.trade._maintenance_admission_turn()
            self.assertGreater(owner.call_count, 0)
            self.assertLessEqual(owner.call_count, 32)
        self.assertGreater(self.market.events.qsize(), 0)

    def test_real_feedback_pipeline_services_new_quotes_between_all_expensive_stages(self):
        presentation = self.market.presentation_prices
        metrics = self.market.metrics
        opportunity = self.trade._dual_opportunity_snapshot
        def stage_one(**kwargs):
            result = presentation(**kwargs)
            self.put('1.0195')
            return result
        def stage_two(**kwargs):
            result = metrics(**kwargs)
            self.put('1.0196')
            return result
        def stage_three(now):
            result = opportunity(now)
            self.put('1.0197')
            return result
        before = self.market.counts['decided']
        with patch.object(self.market, 'presentation_prices', side_effect=stage_one), \
                patch.object(self.market, 'metrics', side_effect=stage_two), \
                patch.object(self.trade, '_dual_opportunity_snapshot', side_effect=stage_three):
            self.trade.step(now=self.h.case.now)
        self.assertEqual(self.market.counts['decided']-before, 3)
        self.assertTrue(self.market.events.empty())
        self.assertEqual(len(self.h.batches), 1)  # All three qualify, submit the pair once.
        self.assertEqual(len(self.h.batches[0]), 2)

    def test_qualifying_quote_during_presentation_sends_pair_before_later_feedback_stage(self):
        presentation = self.market.presentation_prices
        metrics = self.market.metrics
        def first_stage(**kwargs):
            result = presentation(**kwargs)
            self.put('1.01')
            return result
        def next_stage(**kwargs):
            self.assertEqual(len(self.h.batches), 1)
            self.assertEqual(len(self.trade.tracked), 2)
            return metrics(**kwargs)
        with patch.object(self.market, 'presentation_prices', side_effect=first_stage), \
                patch.object(self.market, 'metrics', side_effect=next_stage):
            self.trade.step(now=self.h.case.now)
        self.assertEqual(len(self.h.batches[0]), 2)
        self.assertTrue(self.market.events.empty())
