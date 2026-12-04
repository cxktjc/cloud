"""Real retired-close negative queries, presentation pacing."""
import time
import unittest
from unittest.mock import Mock, patch

from tests import test_forced_close as fixtures
from v9711_live import config as cfg
from v9711_live.execution.client import ExchangeClient
from v9711_live.execution.stream import StreamUnavailable
from v9711_live.execution.ws_direct import DirectTrade
from v9711_live.execution.nonblocking_io import NetworkIO, NetworkPending


class NotFound(Exception):
    code = -2013


class RetiredCloseTests(unittest.TestCase):
    setUp = fixtures.ForcedCloseTests.setUp
    zero = fixtures.ForcedCloseTests.zero
    forced = fixtures.ForcedCloseTests.forced
    def retire(self):
        self.forced()
        self.trade._reconcile_forced_exits(now=self.now)
        self.cid = 'v9712l_close_test'
        self.trade.ledger.unknown_since('c:' + self.cid, now=self.now-1000)
        self.open_rows = []
        self.methods = []
        def broker(method, *args, **kwargs):
            self.methods.append(method)
            if method == 'get_open_orders':
                return self.open_rows
            raise NotFound('Order does not exist')
        self.wire.side_effect = broker

    def probes(self):
        for offset in (0, 6, 17):
            self.trade._cleanup_forced_close_orders(now=self.now+offset)

    def test_repeated_negative_orphan_clears_block_but_preserves_audit_and_pnl(self):
        self.retire()
        balance = self.trade.ledger.state['realized_balance']
        self.probes()
        state = self.trade.ledger.state
        self.assertNotIn('BULLAUSDT', state['forced_close_cleanup'])
        self.assertFalse(self.trade.ledger.owns_client(self.cid))
        self.assertEqual(state['realized_balance'], balance)
        self.assertEqual(len(state['forced_close_history']), 1)
        self.assertEqual(state['forced_close_cleanup_history'][self.cid]['resolution'],
                         'confirmed_inactive_after_external_flat')
        self.assertFalse(self.trade._forced_entry_blocked('BULLAUSDT', now=self.now+1000))
        self.assertEqual(self.methods, ['get_order_by_client_order_id']*2 + ['get_open_orders'])

    def test_one_negative_is_not_absence_and_a_live_orphan_is_not_forgotten(self):
        self.retire()
        self.trade._cleanup_forced_close_orders(now=self.now)
        self.assertTrue(self.trade.ledger.owns_client(self.cid))
        self.open_rows = [dict(symbol='BULLAUSDT', clientOrderId=self.cid,
                              orderId=123, status='NEW', executedQty='0')]
        self.trade.client.cancel = Mock(return_value={})
        for offset in (6, 17):
            self.trade._cleanup_forced_close_orders(now=self.now+offset)
        self.assertIn('BULLAUSDT', self.trade.ledger.state['forced_close_cleanup'])
        self.assertTrue(self.trade.ledger.owns_client(self.cid))
        self.trade.client.cancel.assert_called_once()

    def test_failed_or_malformed_open_order_snapshot_keeps_exact_identity(self):
        for rows in ({}, [dict(symbol='FOREIGN', orderId=123, clientOrderId='foreign')]):
            with self.subTest(rows=rows):
                self.retire()
                self.trade.ledger.state['forced_close_cleanup']['BULLAUSDT']['next_query_epoch'] = 0
                self.open_rows = rows
                self.probes()
                self.assertTrue(self.trade.ledger.owns_client(self.cid))
                self.trade.client._order_queries.clear()

    def test_late_local_exact_order_after_remote_negative_is_not_forgotten(self):
        self.retire()
        original = self.trade.client.stream
        late = dict(symbol='BULLAUSDT', clientOrderId=self.cid,
                    orderId=123, status='NEW', executedQty='0')
        class FreshBarrier:
            health = original.health
            def lookup_order(self, **kwargs):
                return None
            def lookup_order_after(self, **kwargs):
                return late
        self.trade.client.stream = FreshBarrier()
        self.trade.client.cancel = Mock(return_value={})
        self.probes()
        self.assertTrue(self.trade.ledger.owns_client(self.cid))
        self.trade.client.cancel.assert_called_once()

    def test_pending_fresh_barrier_never_releases_identity(self):
        self.retire()
        original = self.trade.client.stream
        class PendingBarrier:
            health = original.health
            def lookup_order(self, **kwargs):
                return None
            def lookup_order_after(self, **kwargs):
                raise StreamUnavailable('fresh read pending')
        self.trade.client.stream = PendingBarrier()
        self.probes()
        self.assertTrue(self.trade.ledger.owns_client(self.cid))

    def test_active_close_cannot_use_retired_absence_recovery(self):
        self.assertFalse(ExchangeClient._retired_close_candidate(
            self.trade.ledger, 'BULLAUSDT', 'v9712l_close_test'))

    def test_nonblocking_query_lane_completes_the_same_inactivity_proof(self):
        self.retire()
        client = self.trade.client
        broker = self.wire.side_effect
        client._broker_call = ExchangeClient._broker_call.__get__(client)
        client._worker_transport = Mock(return_value=Mock(_broker_call=broker))
        io = self.trade._network_io = client.network_io = NetworkIO(workers=1)
        try:
            for index in range(30):
                self.trade._cleanup_forced_close_orders(now=self.now+index*6)
                if 'BULLAUSDT' not in self.trade.ledger.state['forced_close_cleanup']:
                    break
                time.sleep(.005)
                self.trade._drain_network()
            self.assertNotIn('BULLAUSDT', self.trade.ledger.state['forced_close_cleanup'])
            self.assertEqual(self.methods, ['get_order_by_client_order_id']*2 + ['get_open_orders'])
        finally:
            io.shutdown()
            self.trade._network_io = None
            client.network_io = None

    def test_cleanup_queries_live_only_as_long_as_the_orphan_identity(self):
        self.retire()
        row = self.trade.ledger.state['forced_close_cleanup']['BULLAUSDT']
        row['order_id'] = '123'
        io = self.trade._network_io = NetworkIO(workers=1)
        keys = [('query', 'get_order_by_client_order_id', 'BULLAUSDT', self.cid),
                ('query', 'get_order', 'BULLAUSDT', '123'),
                ('query', 'get_open_orders', 'BULLAUSDT')]
        obsolete = ('query', 'get_open_orders', 'FOREIGN')
        try:
            for key in (*keys, obsolete):
                with self.assertRaises(NetworkPending):
                    io.poll(key, lambda: [])
            self.trade._drain_network()
            self.assertEqual(io._query_keys, set(keys))
            self.trade.ledger.state['forced_close_cleanup'].clear()
            self.trade._drain_network()
            self.assertFalse(io._query_keys)
            self.assertFalse(any(io.contains(key) for key in (*keys, obsolete)))
        finally:
            io.shutdown()
            self.trade._network_io = None


class PresentationTests(unittest.TestCase):
    def test_empty_market_queue_cannot_trigger_feedback_each_maintenance(self):
        trade = object.__new__(DirectTrade)
        trade.once = False
        trade._shortlist_maintenance = False
        trade._deferred_presentations = 0
        trade._last_presentation_mono = None
        with patch('time.monotonic', return_value=10):
            self.assertTrue(trade._presentation_due())
        interval = cfg.TradeViewConfig().min_refresh_seconds
        for stamp in (10+interval*.1, 10+interval*.5, 10+interval-.01):
            with patch('time.monotonic', return_value=stamp):
                self.assertFalse(trade._presentation_due())
        with patch('time.monotonic', return_value=10+interval):
            self.assertTrue(trade._presentation_due())
        trade.once = True
        with patch('time.monotonic', return_value=10+interval):
            self.assertTrue(trade._presentation_due())



if __name__ == '__main__':
    unittest.main()
