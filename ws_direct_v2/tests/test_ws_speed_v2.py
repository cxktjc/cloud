"""Decision-local quotes, frozen admission and timed maintenance wakeups."""
import time
import threading
import unittest
from unittest.mock import patch

from tests import test_book_ticker_v2 as fixtures
from v9711_live.execution import ws_market as module
from v9711_live.execution.ws_market import DualMarket


class PriceViewTests(unittest.TestCase):
    setUp = fixtures.DualMarketTests.setUp
    drain = fixtures.DualMarketTests.drain
    quote = fixtures.DualMarketTests.quote

    def test_price_maps_keep_tick_valuation_and_independent_source_validity(self):
        self.quote(tick=1.03, bid=1.01)
        self.assertEqual(self.market.price_maps(), ({'XUSDT': 1.03}, {'XUSDT': 1.01}, {'XUSDT': 1.01}))
        self.market.book.group_failed(1, 'disconnected')
        self.assertEqual(self.market.price_maps(), ({'XUSDT': 1.03}, {}, {'XUSDT': 1.03}))
        self.market.group_failed(1, 'disconnected')
        self.assertEqual(self.market.price_maps(), ({}, {}, {}))
        self.market.book.group_connected(1)
        self.quote(tick=None, bid=1.02, update_id=2)
        self.assertEqual(self.market.price_maps(), ({}, {'XUSDT': 1.02}, {'XUSDT': 1.02}))
        self.quote(tick=None, bid=1.02, quantity=0, update_id=3)
        self.assertEqual(self.market.price_maps(), ({}, {'XUSDT': 1.02}, {'XUSDT': 1.02}))
        self.quote(tick=None, bid=0, quantity=0, update_id=4)
        self.assertEqual(self.market.price_maps(), ({}, {}, {}))

    def test_batch_clock_is_shared_and_elapsed_age_does_not_revoke_positive_quotes(self):
        self.quote()
        views = self.market.price_maps()
        with patch.object(self.market, '_quote_clock', wraps=self.market._quote_clock) as clock:
            self.assertTrue(self.market.entry_prices())
            clock.assert_called_once()
        with patch('time.time', return_value=time.time()+120):
            self.assertEqual(self.market.price_maps(), views)
        self.assertTrue(self.market.entry_prices())

    def test_large_dual_incumbent_view_matches_full_and_uses_batch_path(self):
        from pathlib import Path
        import tempfile

        symbols = [f'S{index}USDT' for index in range(12)]
        with tempfile.TemporaryDirectory() as directory:
            market = DualMarket(symbols, Path(directory)/'prices.json')
            market.group_connected(1)
            market.book.group_connected(1)
            stamp = int(time.time()*1000)
            for index, symbol in enumerate(symbols):
                market.update(symbol, str(2.+index/100), stamp)
                market.update_book(symbol, str(1.+index/100), '3', stamp, index+1)
            while not market.events.empty():
                market.decide(market.events.get_nowait(), lambda event: None)

            with patch.object(market, 'price_maps', wraps=market.price_maps) as full_view:
                expected = market.price_maps(symbols)[2]
                full_view.reset_mock()
                self.assertEqual(market.entry_prices(set(symbols)), expected)
                full_view.assert_not_called()

            market.reject_entry_quotes(symbols[0])
            expected = market.price_maps(symbols)[2]
            self.assertEqual(market.entry_prices(set(symbols)), expected)

    def test_metrics_scan_dual_quotes_once_and_keep_source_counts(self):
        self.quote(tick=None)
        with patch.object(self.market, 'price_maps', wraps=self.market.price_maps) as capture:
            metrics = self.market.metrics()
            capture.assert_called_once_with()
        self.assertEqual((metrics['fresh_symbols'], metrics['bid0_symbols'], metrics['entry_symbols']), (0, 1, 1))

    def test_presentation_price_snapshot_never_becomes_send_authority(self):
        self.quote(tick=1.03, bid=1.01)
        views = self.market.price_maps()
        self.market.book.group_failed(1, 'disconnected after display snapshot')
        with patch.object(self.market, 'price_maps', side_effect=AssertionError('snapshot must be reused')):
            shown = self.market.metrics(price_views=views)
            self.assertEqual((shown['fresh_symbols'], shown['bid0_symbols'], shown['entry_symbols']), (1, 1, 1))
            # The old display bid must not pass the independent live guard.
            sent = self.market.send_quote('XUSDT')
            self.assertIsNone(sent['bid0'])
            self.assertEqual(sent['selected'], 1.03)
        self.assertEqual(self.market.metrics()['bid0_symbols'], 0)

    def test_same_price_new_book_update_refreshes_cache_and_receipt(self):
        self.quote(tick=None, bid=1.01, update_id=1)
        first = self.market.book.latest_ingress['XUSDT']
        received = time.monotonic_ns()
        self.market.book._last_wire_ns = received
        self.market.update_book('XUSDT', '1.01', '3', int(time.time()*1000), 2)
        latest = self.market.book.latest_ingress['XUSDT']
        self.assertEqual(latest.price, first.price)
        self.assertGreater(latest.receive_seq, first.receive_seq)
        self.assertEqual(latest.received_ns, received)
        diagnostic = self.market.quote_diagnostics('XUSDT')['bookTicker']
        self.assertEqual(diagnostic['last_message_outcome'], 'cache_updated')
        self.assertEqual(diagnostic['receive_seq'], latest.receive_seq)

    def test_hybrid_active_batch_matches_per_symbol_quotes_with_one_lock_per_feed(self):
        from contextlib import ExitStack
        from pathlib import Path
        import tempfile
        symbols=[f'S{i}USDT' for i in range(12)]
        with tempfile.TemporaryDirectory() as directory:
            market=DualMarket(symbols,Path(directory)/'unused.json',book_source='relay',
                relay_options=dict(host='127.0.0.1',port=0,secret=b'offline-batch-secret-32-bytes!!!',shards=1))
            for feed in market.quote_feeds:
                feed.group_connected(1)
            stamp=int(time.time()*1000)
            for i,symbol in enumerate(symbols):
                market.update(symbol,'3',stamp)
                # Alternate the newer source. Price alone must not choose the
                # older, cheaper book when the other source has rebounded.
                market.update_book(symbol,'1','2',stamp-(30 if i%2 else 5),i+1,
                    relay_timing=(stamp,stamp,stamp,0))
                market.update_direct_book(symbol,'2','2',stamp-(5 if i%2 else 30),i+1)
            while not market.events.empty():
                market.decide(market.events.get_nowait(),lambda event:None)
            market.reject_entry_quotes(symbols[0])
            expected={s:p for s in symbols if (p:=market.entry_price(s)) is not None}
            risk_expected={s:min(3.,1. if i%2==0 else 2.) for i,s in enumerate(symbols)}
            enters={feed.source:0 for feed in market.quote_feeds}
            class CountingLock:
                def __init__(self,feed):
                    self.lock,self.source=feed._lock,feed.source
                def __enter__(self):
                    enters[self.source]+=1
                    return self.lock.__enter__()
                def __exit__(self,*args):
                    return self.lock.__exit__(*args)
            with ExitStack() as stack:
                for feed in market.quote_feeds:
                    stack.enter_context(patch.object(feed,'_lock',CountingLock(feed)))
                self.assertEqual(market.entry_prices(set(symbols)),expected)
                self.assertEqual(set(enters.values()),{1})
                for source in enters:
                    enters[source]=0
                self.assertEqual(market.risk_prices(set(symbols)),risk_expected)
                self.assertEqual(set(enters.values()),{1})
            market.book.group_failed(1,'relay disconnected')
            self.assertEqual(market.risk_prices(set(symbols)),dict.fromkeys(symbols,2.))
            self.assertEqual(market.entry_prices(set(symbols)),
                {s:p for s in symbols if (p:=market.entry_price(s)) is not None})

    def test_diagnostic_sort_does_not_hold_the_ingress_lock(self):
        self.quote()
        started, release, accepted = threading.Event(), threading.Event(), threading.Event()
        errors = []
        def slow_sort(values, **kwargs):
            started.set()
            if not release.wait(2):
                raise AssertionError('diagnostic sort not released')
            return sorted(values, **kwargs)
        def capture_metrics():
            try:
                self.market.metrics()
            except Exception as exc:
                errors.append(exc)
        with patch.object(module, 'sorted', side_effect=slow_sort, create=True):
            metrics = threading.Thread(target=capture_metrics)
            metrics.start()
            try:
                self.assertTrue(started.wait(1))
                def ingress():
                    self.market.update('XUSDT', '1.03', int(time.time()*1000))
                    accepted.set()
                receiver = threading.Thread(target=ingress)
                receiver.start()
                self.assertTrue(accepted.wait(.5), 'diagnostic sort blocked WS ingestion')
                receiver.join(1)
            finally:
                release.set()
                metrics.join(2)
        self.assertFalse(metrics.is_alive())
        self.assertEqual(errors, [])


class OwnerPriceViewTests(unittest.TestCase):
    setUp = fixtures.DualAdmissionTests.setUp
    target = fixtures.DualAdmissionTests.target
    make_trade = fixtures.DualAdmissionTests.make_trade
    refresh_quotes = fixtures.DualAdmissionTests.refresh_quotes
    place = fixtures.DualAdmissionTests.place
    cancel = fixtures.DualAdmissionTests.cancel
    publish = fixtures.DualAdmissionTests.publish
    event = fixtures.DualAdmissionTests.event
    held = fixtures.DualAdmissionTests.held
    ordinary_plan = fixtures.DualAdmissionTests.ordinary_plan
    plans = fixtures.DualAdmissionTests.plans
    tick = fixtures.DualAdmissionTests.tick
    bid = fixtures.DualAdmissionTests.bid

    def test_exit_wakeup_uses_nearest_due_not_maintenance_interval(self):
        self.trade.positions.update({
            'AUSDT': dict(exit_due_epoch=100.1),
            'BUSDT': dict(exit_due_epoch=102.),
        })
        self.assertAlmostEqual(self.trade._next_exit_wake_delay(now=100.), .1)
        self.assertEqual(self.trade._next_exit_wake_delay(now=100.2), 0.)

    def test_exit_wakeup_excludes_inflight_close_and_respects_retry_cooldown(self):
        self.trade.positions.update({
            'AUSDT': dict(exit_due_epoch=99., close_client_order_id='exact_close'),
            'BUSDT': dict(exit_due_epoch=99., close_retry_after_epoch=101.),
        })
        self.assertEqual(self.trade._next_exit_wake_delay(now=100.), 1.)
        self.trade.positions.pop('BUSDT')
        self.assertEqual(self.trade._next_exit_wake_delay(now=100.), float('inf'))

    def test_exit_wakeup_ignores_missing_deadline(self):
        self.trade.positions['AUSDT'] = dict(quantity=1.)
        self.assertEqual(self.trade._next_exit_wake_delay(now=100.), float('inf'))

    def test_owner_view_refresh_does_not_change_frozen_admission(self):
        self.plans()
        self.tick(1.03)
        self.bid(1.01)
        row = self.trade.tracked['N0USDT']
        self.assertTrue(self.trade._entry_quote_send_allowed('N0USDT', row['client_order_id'], 1.))
        def disconnect_during_decision(*args, **kwargs):
            self.assertEqual(self.trade.refresh_entry_prices()['N0USDT'], 1.01)
            self.trade.market.book.group_failed(1, 'disconnected during planning')
            self.assertTrue(self.trade._entry_quote_send_allowed('N0USDT', row['client_order_id'], 1.))
        with patch.object(self.trade, '_execute_entries_with_prices', side_effect=disconnect_during_decision):
            self.trade._execute_entries({}, 'valid')
        self.assertIsNone(self.trade._cycle_price_maps)
        self.assertEqual(self.trade.refresh_entry_prices()['N0USDT'], 1.03)

    def test_owner_view_clears_when_planning_raises(self):
        with patch.object(self.trade, '_execute_entries_with_prices', side_effect=RuntimeError('failed')):
            with self.assertRaisesRegex(RuntimeError, 'failed'):
                self.trade._execute_entries({}, 'valid')
        self.assertIsNone(self.trade._cycle_price_maps)

    def test_far_price_does_not_rebuild_gate_but_crossing_does(self):
        self.plans()
        self.tick(1.03)
        with patch.object(self.trade, '_publish_entry_gate', wraps=self.trade._publish_entry_gate) as publish:
            self.tick(1.04)
            publish.assert_not_called()
            self.tick(1.018)
            self.assertTrue(publish.called)
        self.assertIn('N0USDT', self.trade.tracked)

    def test_far_price_with_network_completion_still_runs_planner(self):
        self.plans()
        self.tick(1.03)
        with patch.object(self.trade, '_drain_network', return_value=1), \
                patch.object(self.trade, '_execute_entries', wraps=self.trade._execute_entries) as plan:
            self.tick(1.04)
            plan.assert_called_once()

    def test_expired_signal_revokes_gate_even_for_far_price(self):
        self.plans()
        self.tick(1.03)
        self.now += 31
        self.tick(1.04)
        self.assertFalse(self.trade.client.entry_gate['ready'])


if __name__ == '__main__':
    unittest.main()
