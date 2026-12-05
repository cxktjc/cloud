"""Receivers must not wait for file presentation; feedback yields before capture."""
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from tests import test_dual_trade as fixtures
from v9711_live.execution.ws_market import DirectMarket, DualMarket


class MirrorLockTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.market = DualMarket(['XUSDT'], Path(temporary.name)/'unused.json')
        self.stamp = int(time.time()*1000)
        self.market.group_connected(1)
        self.market.book.group_connected(1)
        self.market.update('XUSDT', '1', self.stamp)
        while not self.market.events.empty():
            item = self.market.events.get_nowait()
            self.market.decide(item, lambda _: None)
            self.market.events.task_done()

    def test_slow_mirror_filter_does_not_block_cache_and_keeps_committed_price(self):
        entered, release, updated = threading.Event(), threading.Event(), threading.Event()
        result, errors = [], []
        original = self.market._locked_quote_price
        def slow_filter(*args):
            if threading.current_thread().name == 'test-mirror':
                entered.set()
                if not release.wait(2.):
                    raise TimeoutError('test mirror not released')
            return original(*args)
        def mirror():
            try:
                result.append(self.market.snapshot())
            except Exception as exc:
                errors.append(exc)
        def receive():
            self.market.update('XUSDT', '2', self.stamp+1)
            updated.set()
        with patch.object(self.market, '_locked_quote_price', side_effect=slow_filter):
            writer = threading.Thread(target=mirror, name='test-mirror')
            receiver = threading.Thread(target=receive, name='test-ingress')
            writer.start()
            try:
                self.assertTrue(entered.wait(1.))
                receiver.start()
                self.assertTrue(updated.wait(.3), 'mirror formatting still owns the ingress lock')
                self.assertEqual(self.market.latest_ingress['XUSDT'].price, '2')
            finally:
                release.set()
                writer.join(2.)
                if receiver.ident is not None:
                    receiver.join(2.)
        self.assertFalse(errors, errors)
        self.assertEqual(result[0]['prices']['XUSDT']['price'], '1')
        self.assertEqual(self.market.snapshot()['prices']['XUSDT']['price'], '1')

    def test_mirror_does_not_call_cross_feed_health_or_filter_pool_twice(self):
        with patch.object(self.market, 'healthy', side_effect=AssertionError('no cross-feed health locks')), \
             patch.object(self.market, '_locked_quote_price', wraps=self.market._locked_quote_price) as filtering:
            self.assertEqual(self.market.snapshot()['status'], 'ok')
        self.assertEqual(filtering.call_count, 1)
        self.market.group_connected(1)
        row = self.market.snapshot()
        self.assertEqual(row['status'], 'error')
        self.assertEqual(row['prices'], {})

    def test_same_price_receipts_refresh_during_deduplication(self):
        feed = self.market.book
        self.market.update_book('XUSDT', '1', '2', self.stamp, 1)
        first = feed.latest_ingress['XUSDT']
        feed._last_wire_ns = first.received_ns+1
        self.market.update_book('XUSDT', '1', '3', self.stamp+1, 2)
        second = feed.latest_ingress['XUSDT']
        self.assertGreater(second.receive_seq, first.receive_seq)
        self.assertGreater(second.received_ns, first.received_ns)
        self.assertEqual(second.quantity, '3.0')
        self.assertEqual(feed.counts['unchanged'], 1)


class IngressSpanTests(unittest.TestCase):
    def test_cache_is_updated_before_waiting_for_shared_queue(self):
        market = DirectMarket(['XUSDT'], Path('unused.json'))
        market.group_connected(1)
        started, done, entering_queue = threading.Event(), threading.Event(), threading.Event()
        original_put = market.events.put_quote
        def put_quote(*args, **kwargs):
            entering_queue.set()  # Cache update has finished; mutex acquisition is next.
            return original_put(*args, **kwargs)
        def receive():
            started.set()
            market.update('XUSDT', '1', int(time.time()*1000))
            done.set()
        with patch.object(market.events, 'put_quote', side_effect=put_quote), market.events.mutex:
            thread = threading.Thread(target=receive)
            thread.start()
            self.assertTrue(started.wait(1.))
            self.assertTrue(entering_queue.wait(1.))
            self.assertFalse(done.wait(.025))
            self.assertIn('XUSDT', market.latest_ingress)
        thread.join(1.)
        self.assertTrue(done.is_set())
        row = market._ingress_stalls[-1]
        self.assertEqual(row['stage'], 'queue')
        self.assertGreaterEqual(row['cache_to_queue_ms'], 5.)  # Windows monotonic clock may be quantized.

    def test_waiting_for_cache_lock_is_distinguished_from_wire_age_and_bounded(self):
        market = DirectMarket(['XUSDT'], Path('unused.json'))
        market.group_connected(1)
        started, done = threading.Event(), threading.Event()
        def receive():
            market._last_wire_ns = time.monotonic_ns()
            started.set()
            market.update('XUSDT', '1', int(time.time()*1000))
            done.set()
        with market._lock:
            thread = threading.Thread(target=receive)
            thread.start()
            self.assertTrue(started.wait(1.))
            self.assertFalse(done.wait(.025))
        thread.join(1.)
        self.assertTrue(done.is_set())
        row = market._ingress_stalls[-1]
        self.assertEqual((row['source'],row['symbol'],row['stage']), ('tick','XUSDT','cache'))
        self.assertGreaterEqual(row['lock_wait_ms'], 5.)
        self.assertLess(row['lock_held_ms'], row['lock_wait_ms'])
        for _ in range(40):
            market._record_ingress_stall('XUSDT',time.monotonic_ns(),'queue',cache_to_queue_ms=10.)
        self.assertEqual(len(market.metrics()['ingress_stalls']), 32)


class FeedbackAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.case = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.trade = self.case.trade

    def test_quote_arriving_during_full_pool_metrics_is_dispatched_before_feedback_capture(self):
        market = self.trade.market
        original = market.metrics
        def metrics(**kwargs):
            result = original(**kwargs)
            market.update('N0USDT', '1.01', int(self.case.case.now*1000))
            return result
        with patch.object(market, 'metrics', side_effect=metrics):
            self.trade.step(now=self.case.case.now)
        self.assertEqual(len(self.case.batches), 1)
        shown = self.trade.view.render.call_args.kwargs
        self.assertEqual(len(shown['open_orders']), 2)
        self.assertEqual(shown['pending_group_count'], 1)
        self.assertEqual(len(shown['entry_diagnostics']['selected_to_place']), 2)

