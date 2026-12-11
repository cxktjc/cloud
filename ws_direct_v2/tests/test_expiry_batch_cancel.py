"""Offline REST encoding and real owner/scheduler expiry batches; no account calls."""
import hashlib
import hmac
import json
import threading
import time
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs

from tests import test_dual_trade as fixtures
from v9711_live.execution.client import ExchangeClient
from v9711_live.execution.nonblocking_io import NetworkIO
from v9711_live.exchange import binance_futures_trade_ws as wire


class BatchCancelAdapterTests(unittest.TestCase):
    def setUp(self):
        self.client = ExchangeClient(enabled=True, dry_run=False)
        self.requests = [dict(symbol='牛来USDT', client_order_id=f'cid{i}', order_id=i+10) for i in range(2)]
        self.replies = [dict(symbol='牛来USDT', clientOrderId=f'cid{i}', orderId=i+10,
                             status='CANCELED', executedQty='0', avgPrice='0') for i in range(2)]
        self.client._delete_batch_orders = Mock(return_value=list(reversed(self.replies)))

    def test_signed_delete_uses_a_compact_exact_cid_list_and_one_symbol(self):
        with patch.object(wire, '_rest_signed_request', return_value=self.replies) as send:
            wire.rest_cancel_order_batch('fake-key', 'fake-secret', '牛来usdt', ['cid0', 'cid1'],
                                         recv_window=5000, request_timeout=5)
        args, kwargs = send.call_args
        self.assertEqual(args[:2], ('DELETE', '/fapi/v1/batchOrders'))
        self.assertEqual(args[4], dict(symbol='牛来USDT', origClientOrderIdList='["cid0","cid1"]'))
        self.assertEqual(kwargs, dict(request_timeout=5))

    def test_reordered_responses_match_cids_not_array_positions(self):
        values = self.client.cancel_batch(self.requests)
        for request in self.requests:
            value, error = values[request['client_order_id']]
            self.assertIsNone(error)
            self.assertEqual(value['orderId'], request['order_id'])
        self.client._delete_batch_orders.assert_called_once_with('牛来USDT', ['cid0', 'cid1'])

    def test_http_body_unicode_encoding_and_hmac_cover_the_actual_bytes(self):
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.read.return_value = json.dumps(self.replies).encode()
        with patch.object(wire.binance_network, 'urlopen', return_value=response) as send:
            result = wire.rest_cancel_order_batch('fake-key', 'fake-secret', '牛来USDT', ['cid0', 'cid1'],
                                                  recv_window=5000, request_timeout=5)
        request = send.call_args.args[0]
        body = request.data.decode()
        unsigned, signature = body.rsplit('&signature=', 1)
        fields = parse_qs(unsigned)
        self.assertEqual(request.get_method(), 'DELETE')
        self.assertTrue(request.full_url.endswith('/fapi/v1/batchOrders'))
        self.assertEqual(fields['symbol'], ['牛来USDT'])
        self.assertEqual(json.loads(fields['origClientOrderIdList'][0]), ['cid0', 'cid1'])
        self.assertEqual(signature, hmac.new(b'fake-secret', unsigned.encode(), hashlib.sha256).hexdigest())
        self.assertEqual(result, self.replies)

    def test_negative_code_wins_over_a_success_looking_status(self):
        self.client._delete_batch_orders.return_value = [dict(self.replies[0], code=-2011), self.replies[1]]
        values = self.client.cancel_batch(self.requests)
        self.assertIsNotNone(values['cid0'][1])
        self.assertIsNone(values['cid1'][1])

    def test_missing_invalid_or_excess_quantity_retains_only_the_bad_member(self):
        self.requests[0]['qty'] = 2
        for qty in (None, 'oops', 'nan', 'inf', '-1', '3'):
            with self.subTest(qty=qty):
                self.client._delete_batch_orders.return_value = [dict(self.replies[0], executedQty=qty), self.replies[1]]
                values = self.client.cancel_batch(self.requests)
                self.assertIsNotNone(values['cid0'][1])
                self.assertIsNone(values['cid1'][1])

    def test_existing_rate_limit_cooldown_never_calls_rest(self):
        self.client._broker_rate_limit_until_mono = time.monotonic()+60
        with self.assertRaisesRegex(Exception, 'cooldown'):
            self.client.cancel_batch(self.requests)
        self.client._delete_batch_orders.assert_not_called()

    def test_partial_failure_does_not_turn_unknown_order_into_canceled(self):
        self.client._delete_batch_orders.return_value = [self.replies[0], dict(code=-2011, msg='Unknown order sent.')]
        values = self.client.cancel_batch(self.requests)
        self.assertIsNone(values['cid0'][1])
        self.assertIsNone(values['cid1'][0])
        self.assertIn('-2011', str(values['cid1'][1]))

    def test_wrong_identity_and_duplicate_reply_never_finish_a_member(self):
        for changed in (dict(self.replies[0], symbol='OTHERUSDT'), dict(self.replies[0], orderId=999)):
            self.client._delete_batch_orders.return_value = [changed, self.replies[1]]
            self.assertIsNotNone(self.client.cancel_batch(self.requests)['cid0'][1])
        self.client._delete_batch_orders.return_value = [self.replies[0], self.replies[0]]
        self.assertTrue(all(error is not None for _, error in self.client.cancel_batch(self.requests).values()))

    def test_missing_member_nonlist_and_timeout_are_not_blanket_success(self):
        self.client._delete_batch_orders.return_value = []
        self.assertTrue(all(error is not None for _, error in self.client.cancel_batch(self.requests).values()))
        self.client._delete_batch_orders.return_value = dict(code=200, msg='success')
        with self.assertRaises(RuntimeError):
            self.client.cancel_batch(self.requests)
        self.client._delete_batch_orders.side_effect = TimeoutError('reply lost')
        with self.assertRaises(TimeoutError):
            self.client.cancel_batch(self.requests)

    def test_invalid_request_never_reaches_transport(self):
        for requests in ([], self.requests*6, [self.requests[0]]*2,
                         [self.requests[0], dict(self.requests[1], symbol='OTHERUSDT')]):
            with self.subTest(requests=requests), self.assertRaises(ValueError):
                self.client.cancel_batch(requests)
        self.client._delete_batch_orders.assert_not_called()

    def test_unknown_exchange_id_can_still_cancel_by_exact_client_id(self):
        self.requests[0]['order_id'] = ''
        self.assertIsNone(self.client.cancel_batch(self.requests)['cid0'][1])


class ExpiryBatchOwnerTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade
        self.h.publish(symbols=tuple(f'N{i}USDT' for i in range(8)))
        for i in range(8):
            self.h.event(f'N{i}USDT', 1.018)
        self.clock = [100.]
        self.io = NetworkIO(workers=3, cancel_clock=lambda: self.clock[0])
        self.trade._network_io = self.trade.client.network_io = self.io
        self.release = threading.Event()
        self.addCleanup(self.release.set)
        self.calls = []

    def until(self, predicate):
        deadline = time.perf_counter()+3
        while time.perf_counter() < deadline:
            self.trade._drain_network()
            if predicate():
                return
            threading.Event().wait(.001)
        self.fail('offline expiry scheduler did not complete expected state')

    def expire(self):
        self.h.case.now = self.h.case.bar/1000+180
        self.trade.step(now=self.h.case.now)

    def test_eight_pairs_cancel_in_eight_batches_with_no_clock_advance(self):
        self.expire()
        self.until(lambda: not self.trade.tracked)
        self.assertEqual(len(self.h.cancel_batches), 8)
        self.assertTrue(all(len(cids) == 2 for _, cids in self.h.cancel_batches))
        self.assertEqual(len({cid for _, ids in self.h.cancel_batches for cid in ids}), 16)
        self.assertEqual(self.clock[0], 100.)
        self.assertEqual(self.io._entry_cancel_after, float('-inf'))
        self.trade.client.cancel.assert_not_called()

    def test_queued_normal_cancel_is_promoted_past_its_quiet_period(self):
        cid = next(iter(self.trade.tracked))
        self.io._entry_cancel_after = 160.
        self.trade._cancel_entry(cid, 'dual_plan_withdrawn')
        self.expire()
        self.until(lambda: not self.trade.tracked)
        self.assertEqual(len(self.h.cancel_batches), 8)
        self.assertEqual(sum(cid in ids for _, ids in self.h.cancel_batches), 1)
        self.assertEqual(self.io._entry_cancel_after, 160.)

    def test_one_expiry_request_inflight_and_unrelated_close_keeps_running(self):
        entered = threading.Event()
        def cancel(symbol, ids):
            self.calls.append((symbol, ids))
            entered.set()
            if not self.release.wait(2):
                raise TimeoutError('offline hold not released')
            return self.h.cancel_batch(symbol, ids)
        self.trade.client._delete_batch_orders.side_effect = cancel
        self.expire()
        self.assertTrue(entered.wait(1))
        independent = threading.Event()
        self.io.submit(('close', 'OTHERUSDT', 'test-close'), independent.set, priority=0)
        self.assertTrue(independent.wait(1))
        self.assertEqual(len(self.calls), 1)
        self.release.set()
        self.until(lambda: not self.trade.tracked)

    def test_partial_error_retains_only_that_exact_member_until_real_terminal(self):
        failed = next(iter(self.trade.tracked))
        def cancel(symbol, ids):
            return [dict(code=-2011, msg='Unknown order sent.') if cid == failed else
                    self.h.cancel(symbol=symbol, client_order_id=cid) for cid in reversed(ids)]
        self.trade.client._delete_batch_orders.side_effect = cancel
        self.expire()
        self.until(lambda: self.io.health()['queued']+self.io.health()['running']+self.io.health()['completed'] == 0)
        self.assertEqual(set(self.trade.tracked), {failed})
        self.assertTrue(self.trade.ledger.owns_client(failed))
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 1)
        self.trade._entry_result(failed, dict(self.h.orders[failed], status='CANCELED'))
        self.assertFalse(self.trade.tracked)

    def test_cancel_reply_partial_fill_is_accounted_not_discarded_with_the_batch(self):
        filled = next(iter(self.trade.tracked))
        def cancel(symbol, ids):
            return [dict(self.h.orders[cid], status='CANCELED', executedQty='1', avgPrice='1') if cid == filled else
                    self.h.cancel(symbol=symbol, client_order_id=cid) for cid in ids]
        self.trade.client._delete_batch_orders.side_effect = cancel
        self.expire()
        self.until(lambda: not self.trade.tracked)
        self.assertEqual(self.trade.positions[filled]['quantity'], 1.)
        self.assertFalse(self.h.closes)

    def test_timeout_preserves_all_cids_and_no_new_entry_id_is_allocated(self):
        before = set(self.trade.tracked)
        self.trade.client._delete_batch_orders.side_effect = TimeoutError('batch reply lost')
        self.expire()
        self.until(lambda: sum(self.io.health()[k] for k in ('completed', 'queued', 'running')) == 0)
        self.assertEqual(set(self.trade.tracked), before)
        self.assertTrue(all(self.trade.ledger.owns_client(cid) for cid in before))

    def test_synchronous_fallback_also_groups_same_symbol_without_15s_interval(self):
        self.io.shutdown()
        self.trade._network_io = self.trade.client.network_io = None
        self.trade._dual_sync_cancel_after = time.monotonic()+60
        self.expire()
        self.assertFalse(self.trade.tracked)
        self.assertEqual(len(self.h.cancel_batches), 8)
        self.trade.client.cancel.assert_not_called()

    def test_running_normal_cancel_is_not_duplicated_at_the_bar_boundary(self):
        self.h.case.now += 15
        first = next(iter(self.trade.tracked))
        symbol = self.trade.tracked[first]['symbol']
        entered = threading.Event()
        def normal(**request):
            entered.set()
            if not self.release.wait(2):
                raise TimeoutError('offline normal cancel not released')
            return self.h.cancel(**request)
        self.trade.client.cancel.side_effect = normal
        self.trade._cancel_entry(first, 'dual_plan_withdrawn')
        self.assertTrue(entered.wait(1))
        self.expire()
        self.until(lambda: len(self.trade.tracked) == 2)
        self.assertTrue(all(s != symbol for s, _ in self.h.cancel_batches))
        self.release.set()
        self.until(lambda: not self.trade.tracked)
        self.assertEqual(self.trade.client.cancel.call_count, 1)
        self.assertFalse(any(first in ids for _, ids in self.h.cancel_batches))
        self.assertEqual([len(ids) for s, ids in self.h.cancel_batches if s == symbol], [1])

    def test_fill_removes_queued_expiry_member_without_cancelling_it(self):
        self.h.case.now = self.h.case.bar/1000+180
        first = next(iter(self.trade.tracked))
        with self.trade.entry_cancel_plan():
            for cid in list(self.trade.tracked):
                self.trade._cancel_entry(cid, 'order_bar_expired')
            result = dict(self.h.orders[first], status='FILLED', executedQty='1', avgPrice='1')
            # A full terminal must equal the registered quantity in this case.
            result['executedQty'] = str(self.trade.tracked[first]['qty'])
            self.trade._entry_result(first, result)
        self.until(lambda: not self.trade.tracked)
        self.assertIn(first, self.trade.positions)
        self.assertFalse(any(first in ids for _, ids in self.h.cancel_batches))

    def test_missing_fill_cost_retains_exact_identity_until_priced(self):
        first = next(iter(self.trade.tracked))
        def cancel(symbol, ids):
            return [dict(self.h.orders[cid], status='CANCELED', executedQty='1', avgPrice='0') if cid == first
                    else self.h.cancel(symbol=symbol, client_order_id=cid) for cid in ids]
        self.trade.client._delete_batch_orders.side_effect = cancel
        self.expire()
        self.until(lambda: sum(self.io.health()[k] for k in ('completed', 'queued', 'running')) == 0)
        self.assertEqual(set(self.trade.tracked), {first})
        self.assertEqual(self.trade.tracked[first]['entry_fill_pending']['quantity'], 1)
        self.assertTrue(self.trade.ledger.owns_client(first))
        self.trade._entry_result(first, dict(self.h.orders[first], status='CANCELED', executedQty='1', avgPrice='1'))
        self.assertFalse(self.trade.tracked)
        self.assertEqual(self.trade.positions[first]['quantity'], 1)

    def test_first_expiry_overrides_prebar_failed_ordinary_retry_timer(self):
        self.h.case.now = self.h.case.bar/1000+179
        first = next(iter(self.trade.tracked))
        self.trade.client.cancel.side_effect = TimeoutError('ordinary reply lost')
        self.trade._cancel_entry(first, 'dual_plan_withdrawn')
        self.until(lambda: not self.io.contains(('cancel', self.trade.tracked[first]['symbol'], first)))
        self.assertGreater(self.trade.tracked[first]['cancel_retry_after'], self.h.case.bar/1000+180)
        self.expire()
        self.until(lambda: not self.trade.tracked)
        self.assertTrue(any(first in ids for _, ids in self.h.cancel_batches))
        self.assertEqual(self.trade.client.cancel.call_count, 1)

    def test_unowned_cid_is_not_promoted_or_sent_to_batch(self):
        first = next(iter(self.trade.tracked))
        original = self.trade.ledger.owns_client
        with patch.object(self.trade.ledger, 'owns_client', side_effect=lambda cid: cid != first and original(cid)):
            self.expire()
            self.until(lambda: sum(self.io.health()[k] for k in ('completed', 'queued', 'running')) == 0)
        self.assertIn(first, self.trade.tracked)
        self.assertFalse(any(first in ids for _, ids in self.h.cancel_batches))


class BatchCancelSchedulerTests(unittest.TestCase):
    def test_risk_promotes_an_unsent_expiry_job_to_single_urgent_cancel(self):
        io = NetworkIO(workers=2, cancel_clock=lambda: 100.)
        self.addCleanup(io.shutdown)
        normal, batch, done = [], [], []
        key = ('cancel', 'N0USDT', 'cid')
        io.hold_entry_cancels()
        io.submit(key, lambda: normal.append('sent'), priority=30, entry_cancel=True,
                  cancel_batch_work=lambda requests: batch.append(requests),
                  cancel_batch_request=dict(symbol='N0USDT', client_order_id='cid'),
                  done=lambda value, error: done.append(error))
        self.assertTrue(io.expedite_entry_cancel(key))
        io.release_entry_cancels()
        deadline = time.perf_counter()+2
        while time.perf_counter() < deadline and not done:
            io.drain()
            threading.Event().wait(.001)
        self.assertEqual(normal, ['sent'])
        self.assertEqual(done, [None])
        self.assertFalse(batch)

    def test_same_symbol_twenty_one_jobs_chunk_10_10_1_without_time_advance(self):
        io = NetworkIO(workers=3, cancel_clock=lambda: 100.)
        self.addCleanup(io.shutdown)
        batches, done = [], []
        def work(requests):
            batches.append([r['client_order_id'] for r in requests])
            return {r['client_order_id']: (dict(status='CANCELED'), None) for r in requests}
        io.hold_entry_cancels()
        for i in range(21):
            cid = f'cid{i:02}'
            io.submit(('cancel', 'N0USDT', cid), lambda: self.fail('must batch'), priority=30,
                      entry_cancel=True, cancel_batch_work=work,
                      cancel_batch_request=dict(symbol='N0USDT', client_order_id=cid),
                      done=lambda value, error: done.append((value, error)))
        io.release_entry_cancels()
        deadline = time.perf_counter()+2
        while time.perf_counter() < deadline and len(done) < 21:
            io.drain()
            threading.Event().wait(.001)
        self.assertEqual([len(b) for b in batches], [10, 10, 1])
        self.assertEqual(len(set(sum(batches, []))), 21)
        self.assertEqual(len(done), 21)
        self.assertTrue(all(error is None for _, error in done))
        self.assertEqual(io._entry_cancel_after, float('-inf'))

    def test_malformed_member_outcome_does_not_kill_worker(self):
        io = NetworkIO(workers=1)
        self.addCleanup(io.shutdown)
        outcomes = []
        io.submit(('cancel', 'N0USDT', 'cid'), lambda: None, priority=30, entry_cancel=True,
                  cancel_batch_work=lambda requests: {'cid': 'broken'},
                  cancel_batch_request=dict(symbol='N0USDT', client_order_id='cid'),
                  done=lambda value, error: outcomes.append((value, error)))
        deadline = time.perf_counter()+2
        while time.perf_counter() < deadline and not outcomes:
            io.drain()
            threading.Event().wait(.001)
        self.assertEqual(len(outcomes), 1)
        self.assertIsInstance(outcomes[0][1], RuntimeError)
        continued = threading.Event()
        io.submit(('close', 'OTHERUSDT', 'cid'), continued.set, priority=0)
        self.assertTrue(continued.wait(1))


if __name__ == '__main__':
    unittest.main()
