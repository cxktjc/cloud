"""All transports/state are mocked or temporary; never place real orders."""
from copy import deepcopy
import time
import threading
import unittest
from unittest.mock import Mock, patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.nonblocking_io import NetworkIO
from v9711_live.execution.submit_errors import (
    ConfirmedSubmitRejection, EntrySendDeferred, EntrySendGateRejection,
    EntryQuoteUnavailable, submit_error_is_ambiguous)


class KnownUnsentRetryTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade, self.market = self.h.trade, self.h.trade.market
        self.mono = 100.
        p = patch('time.monotonic', side_effect=lambda: self.mono)
        p.start()
        self.addCleanup(p.stop)
        self.trade._load_dual_signal(self.h.case.now)

    def advance(self, seconds):
        self.h.case.now += seconds
        self.mono += seconds

    def drain(self):
        while not self.market.events.empty():
            event = self.market.events.get_nowait()
            try:
                if event is not None:
                    self.market.decide(event, self.trade.on_tick)
            finally:
                self.market.events.task_done()

    def gate_failure(self):
        with patch.object(self.trade.client, 'entry_signal_guard', return_value=False):
            self.h.event(price=1.018)
        self.assertFalse(self.h.batches)
        self.assertFalse(self.trade.tracked)
        self.assertEqual(len(self.trade._dual_unsent_pending), 1)
        self.assertEqual(len(self.trade._dual_unsent_pending['N0USDT']['plans']), 2)

    def assert_sent_once(self):
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(len(self.h.batches[0]), 2)
        self.assertEqual(len(self.trade.tracked), 2)
        self.assertFalse(self.trade._dual_unsent_pending)

    def test_batch_cooldown_is_known_unsent_and_retries_once_after_deadline(self):
        self.trade.client._broker_rate_limit_until_mono = self.mono+2.
        self.h.event(price=1.018)
        self.assertFalse(self.h.batches)
        self.assertFalse(self.trade.tracked)
        past = list(self.trade.ledger.state['dual_entry_outcomes'].values())
        old_ids = {r['cid'] for r in past}
        self.assertTrue(all(r['retry'] and r['local_unsent_retry'] for r in past))
        for row in past:
            timing = self.trade.session_entries.timings.order(row['cid'])
            self.assertEqual(timing['submit_error_category'], 'local_not_sent')
            self.assertNotIn('send_epoch_ms', timing)
        self.assertAlmostEqual(self.trade._next_exit_wake_delay(now=self.h.case.now), 2.)
        self.advance(1.9)
        self.trade.step(now=self.h.case.now)
        self.assertFalse(self.h.batches)
        self.advance(.11)
        self.trade.step(now=self.h.case.now)  # no new market message required
        self.assert_sent_once()
        self.assertTrue(old_ids.isdisjoint(self.trade.tracked))
        self.advance(.5)
        self.trade.step(now=self.h.case.now)
        self.assert_sent_once()

    def test_same_price_book_only_refresh_after_signal_recovery_retries(self):
        for cache in (self.market.latest_ingress, self.market.processed, self.market.committed):
            cache.pop('N0USDT', None)
        self.market.book.group_connected(1)
        self.drain()
        with patch.object(self.trade.client, 'entry_signal_guard', return_value=False):
            self.market.update_book('N0USDT', '1.017', '2', int(self.h.case.now*1000), 1)
            self.drain()
        self.assertFalse(self.h.batches)
        self.advance(.3)
        before = self.market.book.counts['enqueued']
        self.market.update_book('N0USDT', '1.017', '2', int(self.h.case.now*1000), 2)
        self.drain()
        self.assertEqual(self.market.book.counts['enqueued'], before)
        self.trade.step(now=self.h.case.now)
        self.assert_sent_once()

    def test_persistent_signal_failure_has_no_new_cids_or_busy_timer(self):
        self.gate_failure()
        sequence = self.trade.ledger.state['entry_submission_sequence']
        with patch.object(self.trade.client, 'entry_signal_guard', return_value=False):
            for _ in range(20):
                self.advance(.3)
                self.trade.step(now=self.h.case.now)
                self.assertGreater(self.trade._next_exit_wake_delay(now=self.h.case.now), 0)
        self.assertEqual(self.trade.ledger.state['entry_submission_sequence'], sequence)
        self.assertFalse(self.h.batches)

    def test_local_retry_does_not_require_any_next_ws_message(self):
        self.gate_failure()
        self.advance(.3)
        self.trade.step(now=self.h.case.now)
        self.assert_sent_once()

    def test_frequent_quotes_cannot_allocate_cids_before_local_cooldown_ends(self):
        self.trade.client._broker_rate_limit_until_mono = self.mono+3.
        self.h.event(price=1.018)
        sequence = self.trade.ledger.state['entry_submission_sequence']
        for _ in range(10):
            self.advance(.1)
            self.h.event(price=1.017)
        self.assertEqual(self.trade.ledger.state['entry_submission_sequence'], sequence)
        self.assertFalse(self.h.batches)

    def test_extended_cooldown_defers_without_allocating_another_pair(self):
        self.trade.client._broker_rate_limit_until_mono = self.mono+.5
        self.h.event(price=1.018)
        sequence = self.trade.ledger.state['entry_submission_sequence']
        self.trade.client._broker_rate_limit_until_mono = self.mono+3.
        self.advance(.6)
        self.trade.step(now=self.h.case.now)
        self.assertEqual(self.trade.ledger.state['entry_submission_sequence'], sequence)
        self.assertAlmostEqual(self.trade._next_exit_wake_delay(now=self.h.case.now), 2.4, places=6)
        self.advance(2.41)
        self.trade.step(now=self.h.case.now)
        self.assert_sent_once()

    def test_expired_bar_does_not_retry(self):
        self.gate_failure()
        self.h.case.now = (self.h.case.bar+cfg.BAR_MS+cfg.ENTRY_BAR_ADMISSION_GRACE_MS)/1000+.001
        self.trade._retry_dual_unsent(self.h.case.now)
        self.assertFalse(self.h.batches)
        self.assertFalse(self.trade._dual_unsent_pending)

    def test_withdrawn_or_changed_plan_and_other_session_do_not_retry(self):
        self.gate_failure()
        ticket = deepcopy(self.trade._dual_unsent_pending['N0USDT'])
        templates = deepcopy(self.trade._dual_templates)
        original_payload = deepcopy(self.trade._io_signal[0])
        self.advance(.3)
        for kind in ('withdrawn', 'changed_price', 'changed_session'):
            with self.subTest(kind=kind):
                self.trade._dual_templates = deepcopy(templates)
                self.trade._io_signal = deepcopy(original_payload), 'valid'
                self.trade._put_unsent_retry(deepcopy(ticket), self.h.case.now)
                if kind == 'withdrawn':
                    self.trade._dual_templates = {}
                elif kind == 'changed_price':
                    self.trade._dual_templates['N0USDT']['NEW']['limit_price'] = .8
                else:
                    self.trade._io_signal[0]['signal_session_id'] = 'different'
                self.trade._retry_dual_unsent(self.h.case.now)
                self.assertFalse(self.h.batches)
                self.assertFalse(self.trade._dual_unsent_pending)

    def test_real_timeout_stays_unknown_and_is_never_added_to_local_retry(self):
        self.trade.client._post_batch_orders.side_effect = TimeoutError('lost response')
        self.h.event(price=1.018)
        self.assertEqual(len(self.trade.tracked), 2)
        self.assertTrue(all(r.get('fate_unknown') for r in self.trade.tracked.values()))
        self.assertFalse(self.trade._dual_unsent_pending)
        self.advance(1)
        self.trade._retry_dual_unsent(self.h.case.now)
        self.assertEqual(self.trade.client._post_batch_orders.call_count, 1)

    def test_exchange_timestamp_rejection_is_not_mislabeled_local_unsent(self):
        self.trade.client._post_batch_orders.side_effect = ValueError('Timestamp for this request is outside recvWindow.')
        self.h.event(price=1.018)
        self.assertFalse(self.trade._dual_unsent_pending)
        self.assertTrue(all(not r['retry'] for r in self.trade.ledger.state['dual_entry_outcomes'].values()))

    def test_quote_rejection_does_not_gain_timer_authority_over_rejected_evidence(self):
        with patch.object(self.market, 'send_quote', return_value=dict(tick=None, bid0=None)):
            self.h.event(price=1.018)
        self.assertFalse(self.trade._dual_unsent_pending)
        self.advance(.3)
        self.trade._retry_dual_unsent(self.h.case.now)
        self.assertFalse(self.h.batches)

    def test_retry_that_loses_quote_authority_returns_to_quote_event_gate(self):
        self.gate_failure()
        self.advance(.3)
        with patch.object(self.market, 'send_quote', return_value=dict(tick=None, bid0=None)):
            self.trade.step(now=self.h.case.now)
        self.assertFalse(self.trade._dual_unsent_pending)
        sequence = self.trade.ledger.state['entry_submission_sequence']
        self.advance(.3)
        self.trade._retry_dual_unsent(self.h.case.now)
        self.assertFalse(self.h.batches)
        self.assertEqual(self.trade.ledger.state['entry_submission_sequence'], sequence)

    def test_other_accepted_pair_member_blocks_retry_of_the_whole_pair(self):
        self.gate_failure()
        ticket = deepcopy(self.trade._dual_unsent_pending['N0USDT'])
        self.advance(.3)
        self.trade.step(now=self.h.case.now)
        self.assert_sent_once()
        ticket['plans'].pop('NEW')  # only BASE's local failure was remembered
        self.trade._put_unsent_retry(ticket, self.h.case.now)
        with patch.object(self.trade, '_admit_symbol', side_effect=AssertionError('already owned pair')):
            self.trade._retry_dual_unsent(self.h.case.now)
        self.assert_sent_once()

    def test_capacity_rechecked_at_retry_and_valid_slot_release_can_recover(self):
        self.gate_failure()
        self.advance(.3)
        with patch.object(self.trade, '_new_entry_risk_ready', return_value=False):
            self.trade._retry_dual_unsent(self.h.case.now)
        self.assertFalse(self.h.batches)
        self.assertEqual(len(self.trade._dual_unsent_pending), 1)
        self.advance(.3)
        self.trade.step(now=self.h.case.now)
        self.assert_sent_once()

    def test_restart_restores_only_current_exact_known_unsent_tickets(self):
        self.gate_failure()
        self.trade.ledger.flush_pending()
        restored = DualTrade(enabled=False, nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        restored._load_dual_signal(self.h.case.now)
        self.assertEqual(len(restored._dual_unsent_pending), 1)
        self.assertEqual(len(restored._dual_unsent_pending['N0USDT']['plans']), 2)

    def test_repeated_ticket_updates_keep_heap_and_memory_bounded(self):
        self.gate_failure()
        row = next(iter(self.trade._dual_unsent_pending['N0USDT']['plans'].values()))
        for i in range(1500):
            self.trade._remember_unsent_retry(row, 'dual-test', self.h.case.now+.25+i*.001)
        self.assertEqual(len(self.trade._dual_unsent_pending), 1)
        self.assertLessEqual(len(self.trade._dual_unsent_heap), 34)
        self.assertEqual(len(self.trade._dual_unsent_pending['N0USDT']['plans']), 2)

    def test_current_market_first_retry_clears_timer_without_duplicate_send(self):
        self.gate_failure()
        self.advance(.3)
        self.h.event(price=1.017)
        self.assert_sent_once()
        self.trade.step(now=self.h.case.now)
        self.assert_sent_once()

    def test_due_turn_is_limited_and_does_not_scan_all_candidates(self):
        self.h.publish(symbols=tuple(f'N{i}USDT' for i in range(9)))
        with patch.object(self.trade.client, 'entry_signal_guard', return_value=False):
            for i in range(9):
                self.h.event(f'N{i}USDT', price=1.018)
        self.assertEqual(len(self.trade._dual_unsent_pending), 9)
        self.advance(.3)
        with patch.object(self.trade, '_admit_symbol', return_value=False) as admit:
            self.trade._retry_dual_unsent(self.h.case.now, limit=2, budget_seconds=1.)
        self.assertEqual(admit.call_count, 2)
        self.assertEqual(len(self.trade._dual_unsent_pending), 9)

    def test_late_old_callback_and_revised_limit_cannot_replace_current_ticket(self):
        self.gate_failure()
        ticket = deepcopy(self.trade._dual_unsent_pending['N0USDT'])
        row = deepcopy(ticket['plans']['NEW'])
        for changes in ({'order_bar_open_ms': row['order_bar_open_ms']-cfg.BAR_MS},
                        {'limit_price': .1}):
            self.trade._remember_unsent_retry(dict(row, **changes), 'dual-test', self.h.case.now+1)
        self.assertEqual(self.trade._dual_unsent_pending['N0USDT'], ticket)

    def test_unexpected_owner_error_keeps_pending_ticket_not_a_silent_drop(self):
        self.gate_failure()
        self.advance(.3)
        with patch.object(self.trade, '_admit_symbol', side_effect=RuntimeError('temporary owner failure')):
            with self.assertRaises(RuntimeError):
                self.trade._retry_dual_unsent(self.h.case.now)
        self.assertEqual(len(self.trade._dual_unsent_pending), 1)
        # A separate ingress opportunity may already be due; this failed
        # local-retry ticket itself must still have a future deadline.
        self.assertGreater(self.trade._next_unsent_retry_epoch(), self.h.case.now)

    def test_real_local_io_queue_pressure_recovers_without_next_price_message(self):
        release = threading.Event()
        io = NetworkIO(workers=1, max_jobs=1)
        self.addCleanup(io.shutdown)
        self.addCleanup(release.set)
        io.submit(('hold', 'OTHER', 'busy'), lambda: release.wait(2), done=lambda *_: None, priority=1)
        self.trade._network_io = io
        self.trade.client.network_io = io
        self.h.event(price=1.018)
        self.assertFalse(self.h.batches)
        self.assertFalse(self.trade.tracked)
        self.assertEqual(len(self.trade._dual_unsent_pending), 1)
        release.set()
        self.assertTrue(io._completed_callbacks.wait(1))
        self.trade._drain_network()
        self.advance(.3)
        self.trade.step(now=self.h.case.now)
        self.assertTrue(io._completed_callbacks.wait(1))
        self.trade._drain_network()
        self.assert_sent_once()


class LocalDeferredClassificationTests(unittest.TestCase):
    def test_local_deferrals_are_not_transport_unknowns_but_transport_chains_remain_unknown(self):
        exc = EntrySendDeferred('entry_broker_rate_limit_cooldown', retry_at_mono=100.)
        self.assertFalse(submit_error_is_ambiguous(exc))
        exc.__cause__ = TimeoutError('prior send may have reached exchange')
        self.assertTrue(submit_error_is_ambiguous(exc))

    def test_single_entry_rate_limit_and_reconnect_cooldowns_are_typed_before_transport(self):
        from v9711_live.execution.client import ExchangeClient
        client = ExchangeClient(enabled=False)
        client._broker_rate_limit_until_mono = time.monotonic()+10
        with self.assertRaises(EntrySendDeferred):
            client._broker_call('place_order', before_send=lambda: None)
        client._broker_rate_limit_until_mono = 0
        broker = Mock()
        client.enabled = True
        client._broker = client._io_broker = broker
        client._broker_reconnect_needed = True
        client._broker_reconnect_after_mono = time.monotonic()+10
        with self.assertRaises(EntrySendDeferred) as caught:
            client._broker_call('place_order', before_send=lambda: None)
        self.assertEqual(caught.exception.reason, 'entry_broker_reconnect_cooldown')
        broker.place_order.assert_not_called()

    def test_worker_entry_precheck_uses_typed_cooldown_but_close_behavior_is_unchanged(self):
        from v9711_live.execution.client import ExchangeClient
        client = ExchangeClient(enabled=False)
        client.network_io = Mock()
        client.network_io.in_worker.return_value = True
        client._broker_rate_limit_until_mono = time.monotonic()+10
        with self.assertRaises(EntrySendDeferred):
            client._broker_call('place_order', before_send=lambda: None)
        with self.assertRaises(ConnectionError):
            client._broker_call('place_order', ws_only=True)

    def test_entry_queue_full_is_deferred_but_closed_queue_is_permanent(self):
        io = NetworkIO(workers=1, max_jobs=1)
        release = threading.Event()
        try:
            io.submit(('hold', 'Y', 'busy'), lambda: release.wait(2), priority=1)
            with self.assertRaises(EntrySendDeferred):
                io.submit(('entry', 'X', 'cid'), lambda: None, priority=1)
            with self.assertRaises(ConfirmedSubmitRejection) as caught:
                io.submit(('close', 'X', 'cid'), lambda: None, priority=1)
            self.assertNotIsInstance(caught.exception, EntrySendDeferred)
            release.set()
            io.shutdown()
            with self.assertRaises(ConfirmedSubmitRejection) as caught:
                io.submit(('entry', 'X', 'cid'), lambda: None, priority=1)
            self.assertNotIsInstance(caught.exception, EntrySendDeferred)
        finally:
            release.set()
            io.shutdown()


if __name__ == '__main__':
    unittest.main()
