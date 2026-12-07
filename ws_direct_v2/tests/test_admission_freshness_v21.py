"""Ordinary entries require fresh evidence while valuation retains cached prices."""
from dataclasses import replace
import time
import unittest
from unittest.mock import patch

from tests import test_book_ticker_v2 as fixtures
from v9711_live import config as cfg


class AdmissionFreshnessTests(unittest.TestCase):
    def setUp(self):
        self.case = fixtures.DualAdmissionTests('test_tick_only_qualifies')
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.case.plans(2)
        self.trade = self.case.trade
        self.market = self.trade.market
        self.symbol = 'N0USDT'
        self.stamp = int(time.time()*1000)
        budget = patch.object(cfg, 'WS_MAX_QUEUE_AGE_SECONDS', .5)
        budget.start()
        self.addCleanup(budget.stop)

    def tick_ingress(self, price):
        self.assertTrue(self.market.update(self.symbol, str(price), self.stamp))
        return self.market.latest_ingress[self.symbol]

    def bid_ingress(self, price, update_id=1):
        self.assertTrue(self.market.update_book(self.symbol, str(price), '10', self.stamp, update_id))
        return self.market.book.latest_ingress[self.symbol]

    def age_ingress(self, feed):
        tick = feed.latest_ingress[self.symbol]
        feed.latest_ingress[self.symbol] = replace(tick, received_ns=tick.received_ns-1_645_000_000,
                                                   received_epoch_ms=tick.received_epoch_ms-1645)

    def drain_only(self):
        while not self.market.events.empty():
            self.market.decide(self.market.events.get_nowait(), lambda tick: None)
            self.market.events.task_done()

    def turn(self):
        now = time.time()
        snapshot, status = self.trade.desired_snapshot(now=now)
        self.trade._io_signal = snapshot, status
        self.trade._execute_entries(snapshot, status, now=now, targets={}, final_exit_bar=False)

    def test_old_low_quote_is_valuation_only_and_fresh_book_does_not_revive_it(self):
        self.tick_ingress(1.009)
        self.drain_only()
        self.age_ingress(self.market)
        self.bid_ingress(1.03)  # Newer but outside the admission band.
        self.turn()
        self.assertNotIn(self.symbol, self.trade.tracked)
        self.assertEqual(self.market.prices()[self.symbol], 1.009)
        self.assertEqual(self.market.admission_quote(self.symbol)['selected'], 1.03)

    def test_old_positive_prices_do_not_start_entry_but_fresh_update_does(self):
        self.tick_ingress(1.009)
        self.bid_ingress(1.009)
        self.drain_only()
        self.age_ingress(self.market)
        self.age_ingress(self.market.book)
        self.turn()
        self.assertNotIn(self.symbol, self.trade.tracked)
        self.bid_ingress(1.0089, 2)
        self.market.decide(self.market.events.get_nowait(), self.trade.on_tick)
        self.market.events.task_done()
        self.assertIn(self.symbol, self.trade.tracked)
        row = self.trade.tracked[self.symbol]
        self.assertEqual(row['entry_qualified_by'], 'depth')
        self.assertGreater(self.market.book.latest_ingress[self.symbol].receive_seq, 0)

    def test_old_processed_and_ingress_quotes_are_not_entry_evidence(self):
        tick = self.tick_ingress(1.01)
        self.drain_only()
        self.market.reject_entry_quotes(self.symbol, {'tick': tick.receive_seq-1, 'bid0': 0})
        self.drain_only()
        for name in ('latest_ingress', 'processed'):
            cache = getattr(self.market, name)
            cache[self.symbol] = replace(cache[self.symbol],
                received_ns=cache[self.symbol].received_ns-250_000_000)

        quote = self.market.entry_quote(self.symbol)
        self.assertIsNone(quote['tick'])
        self.assertIsNone(quote['selected'])
        _, _, entries = self.market.price_maps([self.symbol])
        self.assertNotIn(self.symbol, entries)
        self.assertEqual(self.market.prices([self.symbol])[self.symbol], 1.01)

    def test_stale_local_quote_cannot_be_revived_by_other_symbol_event_or_maintenance(self):
        self.tick_ingress(1.009)
        self.drain_only()
        self.age_ingress(self.market)
        processed = self.market.processed[self.symbol]
        self.market.processed[self.symbol] = replace(
            processed, received_ns=processed.received_ns-1_645_000_000,
            received_epoch_ms=processed.received_epoch_ms-1645)
        self.assertTrue(self.market.update('AUSDT', '1.04', self.stamp))
        self.turn()
        self.assertNotIn(self.symbol, self.trade.tracked)
        self.assertEqual(self.market.prices([self.symbol])[self.symbol], 1.009)

    def test_rejected_unchanged_bid_gets_one_owner_wake_for_retry(self):
        self.tick_ingress(1.04)
        self.drain_only()
        before = self.bid_ingress(1.009, 1)
        self.drain_only()
        self.market.reject_entry_quotes(self.symbol, {'tick': 0, 'bid0': before.receive_seq-1})
        retry = self.bid_ingress(1.009, 2)
        self.assertEqual(retry.price, before.price)
        self.assertEqual(self.market.events.qsize(), 1)
        self.market.decide(self.market.events.get_nowait(), self.trade.on_tick)
        self.market.events.task_done()
        self.assertIn(self.symbol, self.trade.tracked)
        row = self.trade.tracked[self.symbol]
        timing = self.trade.session_entries.timings.order(row['client_order_id'])
        self.assertEqual(timing['received_epoch_ms'], retry.received_epoch_ms)
        self.assertLess(timing['latencies_ms']['quote_to_decision'], 25)

    def test_maintenance_shortlist_cannot_start_cached_ordinary_entry(self):
        from unittest.mock import Mock

        ordinary = dict(symbol='N0USDT')
        follow = dict(symbol='AUSDT', signal_follow=True)
        self.trade._maintenance_mark = 1
        self.trade._network_io = object()
        self.trade._last_presentation_mono = time.monotonic()
        self.trade._fast_snapshot = Mock(return_value={'desired': [ordinary, follow]})
        self.trade._execute_entries_batched = Mock(return_value=None)
        self.trade._execute_entries({'signal_ready': True, 'desired': []}, 'valid',
                                    now=time.time(), targets={}, final_exit_bar=False)
        working = self.trade._execute_entries_batched.call_args.args[0]
        self.assertEqual(working['desired'], [follow])

    def test_uses_latest_unprocessed_prices_and_matching_timestamp(self):
        self.tick_ingress(1.03)
        self.drain_only()
        self.market.book._last_wire_ns = time.monotonic_ns() - 5_000_000
        self.bid_ingress(1.012)
        newest = self.tick_ingress(1.012)
        self.turn()  # planner did not consume either queued quote
        row = self.trade.tracked[self.symbol]
        self.assertEqual(row['entry_qualified_by'], 'all')
        self.assertEqual(row['entry_quote_source'], 'tick')  # equal prices, use newer evidence
        timing = self.trade.session_entries.timings.order(row['client_order_id'])
        self.assertEqual(timing['received_epoch_ms'], newest.received_epoch_ms)
        self.assertEqual(self.market.prices()[self.symbol], 1.03)


if __name__ == '__main__':
    unittest.main()
