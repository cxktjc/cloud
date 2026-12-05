"""A newer quote may recover an unsent rejection without a blanket delay."""
import unittest
from unittest.mock import patch

from tests import test_dual_trade as fixtures
from v9711_live.execution.submit_errors import EntryQuoteUnavailable


class DualQuoteRetryTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade, self.market = self.h.trade, self.h.trade.market
        self.initial_unfinished = self.market.events.unfinished_tasks

    def drain(self):
        while not self.market.events.empty():
            event = self.market.events.get_nowait()
            try:
                if event is None:
                    self.trade._drain_network()
                else:
                    self.market.decide(event, self.trade.on_tick)
            finally:
                self.market.events.task_done()

    def reject_first_quote(self):
        original = self.market.send_quote
        injected = False
        def rebound(symbol):
            nonlocal injected
            if not injected:
                injected = True
                self.old_crossing = self.market.processed[symbol]
                self.market.update(symbol, '1.03', int(self.h.case.now*1000))
            return original(symbol)
        with patch.object(self.market, 'send_quote', side_effect=rebound):
            self.h.event(price=1.018)
        self.assertFalse(self.h.batches)
        self.assertFalse(self.trade.tracked)
        self.assertEqual(len(self.trade.ledger.state['dual_entry_outcomes']), 2)

    def test_newer_valid_quote_retries_immediately_after_unsent_pair_rejection(self):
        self.reject_first_quote()
        # Keep wall time unchanged: this is new ingress, not expiry of a timer.
        self.h.event(price=1.014)
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(len(self.h.batches[0]), 2)
        self.assertEqual(len(self.trade.tracked), 2)

    def test_identical_rejected_ingress_cannot_retry_after_time_backoff(self):
        self.reject_first_quote()
        submissions = self.trade.ledger.state['entry_submission_sequence']
        # No newer evidence arrives. An older queued crossing must not regain
        # authority just because the retry timer would otherwise have elapsed.
        self.h.case.now += .3
        self.trade._admit_symbol('N0USDT', self.old_crossing, self.h.case.now)
        self.assertEqual(self.trade.ledger.state['entry_submission_sequence'], submissions)
        self.assertFalse(self.h.batches)

    def test_account_gate_rejection_keeps_backoff_without_discarding_quotes(self):
        error = EntryQuoteUnavailable('account stream unavailable before send', retry_gate='account')
        with patch.object(self.trade.client, '_check_entry_market', side_effect=error):
            self.h.event(price=1.014)
        self.assertFalse(self.h.batches)
        self.assertFalse(self.trade.tracked)
        self.assertFalse(self.market._entry_reject_cutoffs)
        self.assertTrue(all(r['retry_after'] == self.h.case.now+.25
            for r in self.trade.ledger.state['dual_entry_outcomes'].values()))
        submissions = self.trade.ledger.state['entry_submission_sequence']
        self.h.event(price=1.013)
        self.assertEqual(self.trade.ledger.state['entry_submission_sequence'], submissions)
        self.h.case.now += .3
        self.h.event(price=1.012)
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(len(self.h.batches[0]), 2)

    def test_new_same_price_tick_refresh_recovers_quote_rejection(self):
        def unavailable(symbol):
            latest = self.market.latest_ingress[symbol]
            return dict(tick=None, bid0=None, source=None,
                observed_watermarks={'tick': latest.receive_seq, 'bid0': 0})
        with patch.object(self.market, 'send_quote', side_effect=unavailable):
            self.h.event(price=1.018)
        self.assertFalse(self.h.batches)
        cutoff = self.market._entry_reject_cutoffs['N0USDT']['tick']
        self.assertIsNone(self.market.admission_quote('N0USDT')['selected'])
        # A distinct message is new evidence even with identical T and price;
        # quote-retry wake must bypass the ordinary equal-trade coalescer.
        self.h.event(price=1.018)
        self.assertGreater(self.market.latest_ingress['N0USDT'].receive_seq, cutoff)
        self.assertEqual(len(self.h.batches), 1)

    def test_pair_rejection_fences_max_watermarks_without_erasing_newer_ingress(self):
        failure_views = []
        def unavailable(symbol):
            # NEW and BASE may be checked on different ingress sequences.
            self.market.update(symbol, '1.03', int(self.h.case.now*1000))
            seq = self.market.latest_ingress[symbol].receive_seq
            failure_views.append(seq)
            return dict(tick=None, bid0=None, source=None,
                observed_watermarks={'tick': seq, 'bid0': 0})
        with patch.object(self.market, 'send_quote', side_effect=unavailable):
            self.h.event(price=1.018)
        self.assertEqual(len(failure_views), 2)
        self.assertEqual(self.market._entry_reject_cutoffs['N0USDT']['tick'], max(failure_views))
        self.assertFalse(self.h.batches)
        self.h.event(price=1.014)
        self.assertEqual(len(self.h.batches), 1)

    def test_quote_received_before_rejection_callback_keeps_its_newer_authority(self):
        original = self.trade.client.place_dual_limit_pair
        first = True
        failed_seq = None
        def pair(requests):
            nonlocal first, failed_seq
            if not first:
                return original(requests)
            first = False
            failed_seq = self.market.latest_ingress['N0USDT'].receive_seq
            view = dict(tick=None, bid0=None, source=None,
                observed_watermarks={'tick': failed_seq, 'bid0': 0})
            with patch.object(self.market, 'send_quote', return_value=view):
                result = original(requests)
            # Worker has finished its failed view; owner callback has not run.
            self.market.update('N0USDT', '1.014', int(self.h.case.now*1000))
            return result
        with patch.object(self.trade.client, 'place_dual_limit_pair', side_effect=pair):
            self.h.event(price=1.018)
        self.assertEqual(self.market._entry_reject_cutoffs['N0USDT']['tick'], failed_seq)
        self.assertGreater(self.market.latest_ingress['N0USDT'].receive_seq, failed_seq)
        self.assertEqual(len(self.h.batches), 1)

    def coalesced_before_callback(self, *, full=False):
        self.market.coalesce_equal_trades = True
        original = self.trade.client.place_dual_limit_pair
        first = True
        def pair(requests):
            nonlocal first
            if not first:
                return original(requests)
            first = False
            latest = self.market.latest_ingress['N0USDT']
            view = dict(tick=None, bid0=None, source=None,
                observed_watermarks={'tick': latest.receive_seq, 'bid0': 0})
            with patch.object(self.market, 'send_quote', return_value=view):
                result = original(requests)
            before = self.market.counts['enqueued']
            self.market.update('N0USDT', '1.018', int(self.h.case.now*1000))
            self.assertEqual(self.market.counts['enqueued'], before)
            if full:
                self.market.events.maxsize = 1
                self.market.update('N1USDT', '1.1', int(self.h.case.now*1000))
                self.assertEqual(self.market.events.qsize(), 1)
            return result
        with patch.object(self.trade.client, 'place_dual_limit_pair', side_effect=pair):
            self.h.event(price=1.018)
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(self.trade.ledger.state['entry_submission_sequence'], 4)
        self.assertEqual(len(self.trade.tracked), 2)
        self.assertFalse(self.market.events._rescreen)
        self.assertEqual(self.market.events.unfinished_tasks, self.initial_unfinished)

    def test_coalesced_same_price_before_callback_is_requeued_once(self):
        self.coalesced_before_callback()

    def test_coalesced_retry_defers_when_full_then_preserves_queue_accounting(self):
        self.coalesced_before_callback(full=True)

    def test_replay_uses_real_tick_once_and_does_not_refresh_expired_evidence(self):
        self.market.coalesce_equal_trades = True
        self.market.update('N0USDT', '1.018', int(self.h.case.now*1000))
        while not self.market.events.empty():
            event = self.market.events.get_nowait()
            self.market.decide(event, lambda _: None)
            self.market.events.task_done()
        failed_view = self.market.send_quote('N0USDT')['observed_watermarks']
        self.market.update('N0USDT', '1.018', int(self.h.case.now*1000))
        latest = self.market.latest_ingress['N0USDT']
        self.assertTrue(self.market.events.empty())
        clock = self.market._quote_clock()
        old = (clock[0]+.2, clock[1]+.2, clock[2]+200_000_000)
        with patch.object(self.market, '_quote_clock', return_value=old):
            self.market.reject_entry_quotes('N0USDT', failed_view)
        self.assertTrue(self.market.events.empty())
        self.assertFalse(self.market.events._rescreen)
        self.market.reject_entry_quotes('N0USDT', failed_view)
        self.market.reject_entry_quotes('N0USDT', failed_view)
        self.assertEqual(self.market.events.qsize(), 1)
        self.assertNotIn('N0USDT', self.market._entry_recheck_symbols)
        self.assertIn('N0USDT', self.market.book._entry_recheck_symbols)
        self.market.update('N0USDT', '1.018', int(self.h.case.now*1000))
        self.assertEqual(self.market.events.qsize(), 1)
        self.assertIn('N0USDT', self.market.book._entry_recheck_symbols)
        event = self.market.events.get_nowait()
        self.assertIs(event, latest)
        self.assertEqual(event.received_ns, latest.received_ns)
        self.market.decide(event, lambda _: None)
        self.market.events.task_done()
        self.assertEqual(self.market.events.unfinished_tasks, self.initial_unfinished)

    def test_new_same_price_bid_refresh_recovers_quote_rejection(self):
        self.market.update('N0USDT', '1.06', int(self.h.case.now*1000))
        self.drain()
        def unavailable(symbol):
            latest = self.market.book.latest_ingress[symbol]
            return dict(tick=None, bid0=None, source=None,
                observed_watermarks={'tick': 0, 'bid0': latest.receive_seq})
        with patch.object(self.market, 'send_quote', side_effect=unavailable):
            self.market.update_book('N0USDT', '1.018', '5', int(self.h.case.now*1000), 1)
            self.drain()
        self.assertFalse(self.h.batches)
        cutoff = self.market._entry_reject_cutoffs['N0USDT']['bid0']
        self.market.update_book('N0USDT', '1.018', '5', int(self.h.case.now*1000), 2)
        self.drain()
        self.assertGreater(self.market.book.latest_ingress['N0USDT'].receive_seq, cutoff)
        self.assertEqual(len(self.h.batches), 1)

    def test_exact_same_bar_touch_survives_rejection_cutoff_and_rebound(self):
        self.reject_first_quote()
        self.market.update('N0USDT', '.999', int(self.h.case.now*1000))
        touch = self.market.latest_ingress['N0USDT']
        self.market.update('N0USDT', '1.03', int(self.h.case.now*1000))
        self.market.reject_entry_quotes('N0USDT',
            self.market.send_quote('N0USDT')['observed_watermarks'])
        self.assertLessEqual(touch.receive_seq, self.market._entry_reject_cutoffs['N0USDT']['tick'])
        self.assertIsNone(self.market.admission_quote('N0USDT')['selected'])
        self.assertTrue(self.trade._admit_symbol('N0USDT', touch, self.h.case.now))
        self.assertEqual(len(self.h.batches), 1)
        for row in self.trade.tracked.values():
            self.assertEqual(row['entry_touch_evidence']['price'], .999)
            self.assertEqual(self.trade.session_entries.timings.order(row['client_order_id'])[
                'entry_send_check'], 'touch_preserved')
