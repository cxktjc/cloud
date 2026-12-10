"""Offline Signal eligibility -> incremental Trade WS subscription regression."""
import asyncio
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from collectors import ticker_ws, ws_subscriptions
from collectors.ws_subscriptions import DynamicSubscriptions
from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.dual_signal import build_dual_candidates
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.ws_market import DirectMarket, DualMarket


async def eventually(predicate, timeout=1.):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(.001)


class Socket:
    def __init__(self):
        self.frames = asyncio.Queue()
        self.requests = []
        self.closed = asyncio.Event()

    async def send(self, raw):
        request = json.loads(raw)
        self.requests.append(request)
        await self.frames.put(json.dumps(dict(id=request['id'], result=None)))

    async def recv(self, decode=False):
        value = await self.frames.get()
        if isinstance(value, Exception):
            raise value
        return value

    async def close(self, **kwargs):
        self.closed.set()
        await self.frames.put(RuntimeError('socket closed'))


class SubscriptionTransportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.policy = DynamicSubscriptions()
        self.socket = Socket()
        self.connections = []
        self.stop = asyncio.Event()
        self.state = Mock()
        self.state.market_ingress = self.state.group_received_in_update = True
        self.state.update.return_value = True
        self.state.update_book.return_value = True
        self.addCleanup(patch.stopall)
        patch.object(ws_subscriptions, 'CONTROL_INTERVAL', 0.).start()
        test = self
        class Connection:
            async def __aenter__(self):
                test.connections.append(test.socket)
                return test.socket
            async def __aexit__(self, *args):
                pass
        patch.object(ticker_ws.websockets, 'connect', return_value=Connection()).start()

    async def start(self, stream='aggTrade'):
        self.task = asyncio.create_task(ticker_ws.consume_group(['XUSDT', 'YUSDT'], self.state,
            base=ticker_ws.MARKET_SUBSCRIBE_WS_BASE, stream_kind=stream,
            ping_interval=30, ping_timeout=20, read_timeout=None, reconnect_before=None,
            stop=self.stop, group_index=1, subscribe=True, subscriptions=self.policy))
        self.addAsyncCleanup(self.finish)
        await asyncio.sleep(0)

    async def finish(self):
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        self.assertFalse([task for task in asyncio.all_tasks()
                          if task.get_coro().__qualname__ == 'SubscriptionSession.run'])

    async def quote(self, symbol, stream='aggTrade'):
        await self.socket.frames.put(json.dumps(dict(e=stream, s=symbol,
            T=int(time.time()*1000), p='1.0', q='1', b='1.0', B='2', a='1.1', A='2', u=12)))

    async def test_startup_has_no_connection_until_signal_policy_is_nonempty(self):
        await self.start()
        await asyncio.sleep(.01)
        self.assertEqual(self.connections, [])
        self.assertEqual(self.socket.requests, [])
        self.policy.update({'XUSDT'})
        await eventually(lambda: len(self.socket.requests) == 1)
        self.assertEqual(self.socket.requests[0]['params'], ['xusdt@aggTrade'])
        await self.quote('XUSDT')
        await eventually(lambda: self.state.update.call_count == 1)

    async def test_policy_changes_subscribe_unsubscribe_without_reconnect_or_rejected_frames(self):
        self.policy.update({'XUSDT'})
        await self.start()
        await eventually(lambda: len(self.socket.requests) == 1)
        self.policy.update({'YUSDT'})
        await eventually(lambda: len(self.socket.requests) == 3)
        self.assertEqual([(r['method'], r['params']) for r in self.socket.requests], [
            ('SUBSCRIBE', ['xusdt@aggTrade']), ('SUBSCRIBE', ['yusdt@aggTrade']),
            ('UNSUBSCRIBE', ['xusdt@aggTrade'])])
        await self.quote('XUSDT')
        await self.quote('YUSDT')
        await eventually(lambda: self.state.update.call_count == 1)
        self.assertEqual(self.state.update.call_args.args[0], 'YUSDT')
        self.assertEqual(len(self.connections), 1)

    async def test_bookticker_empty_then_reeligible_keeps_socket_and_restores_only_target(self):
        self.policy.update({'XUSDT'})
        await self.start('bookTicker')
        await eventually(lambda: len(self.socket.requests) == 1)
        self.policy.update(set())
        await eventually(lambda: len(self.socket.requests) == 2)
        self.assertEqual(self.socket.requests[-1]['method'], 'UNSUBSCRIBE')
        self.policy.update({'YUSDT'})
        await eventually(lambda: len(self.socket.requests) == 3)
        await self.quote('YUSDT', 'bookTicker')
        await eventually(lambda: self.state.update_book.call_count == 1)
        self.assertEqual(self.socket.requests[-1]['params'], ['yusdt@bookTicker'])
        self.assertEqual(len(self.connections), 1)

    async def test_unchanged_policy_does_not_send_controls(self):
        self.policy.update({'XUSDT'})
        await self.start()
        await eventually(lambda: len(self.socket.requests) == 1)
        for _ in range(100):
            self.policy.update({'XUSDT'})
        await asyncio.sleep(.01)
        self.assertEqual(len(self.socket.requests), 1)

    async def test_market_frames_do_not_create_subscription_tasks(self):
        self.policy.update({'XUSDT'})
        await self.start()
        await eventually(lambda: len(self.socket.requests) == 1)
        await self.quote('XUSDT')
        await eventually(lambda: self.state.update.call_count == 1)
        with patch.object(asyncio, 'create_task', wraps=asyncio.create_task) as create:
            for _ in range(128):
                await self.quote('XUSDT')
            await eventually(lambda: self.state.update.call_count == 129)
            create.assert_not_called()

    async def test_missing_ack_closes_socket_instead_of_silent_subscription_failure(self):
        async def send_without_ack(raw):
            self.socket.requests.append(json.loads(raw))
        self.socket.send = send_without_ack
        self.policy.update({'XUSDT'})
        with patch.object(ws_subscriptions, 'ACK_TIMEOUT', .01):
            await self.start()
            await asyncio.wait_for(self.socket.closed.wait(), 1)
        await eventually(lambda: self.state.group_failed.called)

    async def test_control_pacing_coalesces_superseded_eligibility(self):
        self.policy.update({'XUSDT'})
        with patch.object(ws_subscriptions, 'CONTROL_INTERVAL', .03):
            await self.start()
            await eventually(lambda: len(self.socket.requests) == 1)
            self.policy.update({'XUSDT', 'YUSDT'})
            await asyncio.sleep(.005)
            self.policy.update({'XUSDT'})
            await asyncio.sleep(.04)
        self.assertEqual(len(self.socket.requests), 1)

    async def test_reconnect_restores_latest_subset_not_original_universe(self):
        self.policy.update({'XUSDT'})
        await self.start('bookTicker')
        await eventually(lambda: len(self.socket.requests) == 1)
        self.policy.update({'YUSDT'})
        await eventually(lambda: len(self.socket.requests) == 3)
        await self.socket.frames.put(RuntimeError('test disconnect'))
        await eventually(lambda: len(self.connections) == 2 or self.task.done(), timeout=2.)
        if self.task.done():
            await self.task
        await eventually(lambda: len(self.socket.requests) == 4)
        self.assertEqual(self.socket.requests[-1]['params'], ['yusdt@bookTicker'])


class MarketSubscriptionTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.market = DualMarket(['XUSDT', 'YUSDT'], Path(root.name)/'prices.json', group_size=1)
        self.market.set_signal_subscriptions({'XUSDT', 'YUSDT'})

    def drain(self):
        while not self.market.events.empty():
            tick = self.market.events.get_nowait()
            try:
                if tick is not None:
                    self.market.decide(tick, lambda _: None)
            finally:
                self.market.events.task_done()

    def test_removed_symbol_is_fenced_even_after_resubscribe_and_old_queue_replay(self):
        stamp = int(time.time()*1000)
        self.market.update('XUSDT', '1', stamp)
        old = self.market.events.get_nowait()
        self.addCleanup(self.market.events.task_done)
        self.market.set_signal_subscriptions({'YUSDT'})
        self.assertFalse(self.market.update('XUSDT', '.9', stamp))
        self.market.set_signal_subscriptions({'XUSDT', 'YUSDT'})
        owner = Mock()
        self.assertFalse(self.market.decide(old, owner))
        self.assertFalse(self.market._complete_far(old))
        owner.assert_not_called()
        self.assertNotIn('XUSDT', self.market.processed)
        self.assertIsNone(self.market._locked_quote_price(self.market, old, self.market._quote_clock()))
        self.assertTrue(self.market.update('XUSDT', '1', stamp+1))
        self.drain()
        self.assertEqual(self.market.processed['XUSDT'].exchange_ms, stamp+1)

    def test_other_symbol_and_generation_are_unchanged_when_one_is_removed(self):
        stamp = int(time.time()*1000)
        for symbol in ('XUSDT', 'YUSDT'):
            self.market.update_book(symbol, '1', '2', stamp, 1)
        self.drain()
        original = self.market.book.processed['YUSDT']
        self.market.set_signal_subscriptions({'YUSDT'})
        self.assertIs(self.market.book.processed['YUSDT'], original)
        self.assertEqual(self.market.book.generation[original.group], original.generation)
        self.assertNotIn('XUSDT', self.market.book.latest_ingress)
        self.assertFalse(self.market.update_book('XUSDT', '.9', '2', stamp, 2))
        self.assertTrue(self.market.update_book('YUSDT', '1.01', '2', stamp, 2))

    def test_depth_relay_subscriptions_and_protocol_are_untouched(self):
        relay = DualMarket(['XUSDT', 'YUSDT'], self.market.output, book_source='relay',
            relay_options=dict(host='127.0.0.1', port=0, secret=b'x'*32, shards=2))
        relay.set_signal_subscriptions({'XUSDT'})
        self.assertEqual(relay._subscription_symbols, frozenset({'XUSDT'}))
        self.assertEqual(relay.direct_book._subscription_symbols, frozenset({'XUSDT'}))
        self.assertIsNone(relay.book._subscription_symbols)
        self.assertTrue(relay.update_book('YUSDT', '1', '2', int(time.time()*1000), 1))
        self.assertFalse(relay.update_direct_book('YUSDT', '1', '2', int(time.time()*1000), 1))

    def test_active_group_mirror_and_metrics_do_not_wait_for_ineligible_groups(self):
        self.market.set_signal_subscriptions({'XUSDT'})
        self.market.update('XUSDT', '1', int(time.time()*1000))
        self.drain()
        snapshot = self.market.snapshot()
        self.assertEqual(snapshot['status'], 'ok')
        self.assertEqual(snapshot['groups_total'], 1)
        self.assertEqual(self.market.metrics()['subscribed'], 1)
        self.assertEqual(self.market.book.metrics()['subscribed'], 1)

    def test_repeated_policy_cycles_keep_retired_quote_watermarks_bounded(self):
        for _ in range(100):
            self.market.set_signal_subscriptions({'XUSDT'})
            self.market.set_signal_subscriptions({'YUSDT'})
        self.assertLessEqual(len(self.market._subscription_cutoffs), len(self.market.symbols))
        self.assertLessEqual(len(self.market.book._subscription_cutoffs), len(self.market.symbols))


class SignalSubscriptionTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade

    def publish(self):
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        self.trade._load_dual_signal(self.h.case.now)

    def selected(self):
        return self.trade.market._subscription_symbols

    def test_constructor_starts_empty_before_first_ready_signal(self):
        trade = DualTrade(enabled=False, nonblocking_io=False)
        self.addCleanup(trade.shutdown_io)
        self.assertEqual(trade.market._subscription_symbols, frozenset())
        feed = trade.market.direct_book or trade.market.book
        self.assertEqual(feed._subscription_symbols, frozenset())

    def test_uses_real_signal_qv_eligibility_including_base_only_not_price_distance(self):
        bar = self.h.case.bar
        symbols = ('N0USDT', 'N1USDT', 'N2USDT', 'N3USDT')
        bars = {s: [SimpleNamespace(open_time_ms=bar-cfg.BAR_MS, close=1.)] for s in symbols}
        features = {s: dict(qv20=qv, dvol20=.001) for s, qv in zip(symbols, (5., 15., 30., 0.))}
        with patch('v9711_live.dual_signal.completed_features', return_value=features):
            rows, reason = build_dual_candidates(bars, symbols, bar, SimpleNamespace(new=10., base=20.),
                                                price_reference='previous_close')
        self.assertEqual(reason, 'ready')
        self.h.payload['candidate_templates'] = rows
        self.publish()
        self.assertEqual(self.selected(), frozenset({'N0USDT', 'N1USDT'}))
        self.assertEqual(set(self.trade._dual_templates['N1USDT']), {'BASE'})
        # The next completed Signal bar removes N0, admits N2, retains N1.
        for row in rows:
            row['order_bar_open_ms'] += cfg.BAR_MS
            row['symbol'] = 'N2USDT' if row['symbol'] == 'N0USDT' else row['symbol']
        self.publish()
        self.assertEqual(self.selected(), frozenset({'N1USDT', 'N2USDT'}))

    def test_not_ready_signal_keeps_only_owned_pending_and_position_symbols(self):
        self.trade.tracked['pending'] = dict(symbol='AUSDT', cancel_requested=True)
        self.trade.positions['position'] = dict(symbol='BUSDT')
        self.h.payload['signal_ready'] = False
        self.publish()
        self.assertEqual(self.selected(), frozenset({'AUSDT', 'BUSDT'}))
        self.trade.tracked.clear()
        self.trade.positions.clear()
        self.trade._load_dual_signal(self.h.case.now)
        self.assertEqual(self.selected(), frozenset())

    def test_eligible_signal_follows_keep_quotes_when_no_current_candidate(self):
        bar = self.h.case.bar-cfg.BAR_MS
        self.h.payload.update(candidate_templates=[], target_positions=[dict(
            symbol='AUSDT', strategy_leg='NEW', position_id='follow', plan_key='follow-plan',
            entry_bar_open_ms=bar, limit_price=1., quantity=5., exit_due_epoch=self.h.case.now+300)])
        self.publish()
        self.assertEqual(self.selected(), frozenset({'AUSDT'}))

    def test_expired_signal_drops_candidates_but_not_owned_symbols(self):
        self.publish()
        self.trade.tracked['unknown'] = dict(symbol='CUSDT')
        self.trade._load_dual_signal(self.h.case.now+31)
        self.assertEqual(self.selected(), frozenset({'CUSDT'}))

    def test_unchanged_ticks_do_not_rebuild_subscription_sets_or_force_epoch_maps(self):
        with patch.object(self.trade.market, 'set_signal_subscriptions',
                          wraps=self.trade.market.set_signal_subscriptions) as publish:
            self.trade._load_dual_signal(self.h.case.now)
            epochs = self.trade._dual_force_owner_epochs
            for _ in range(100):
                self.trade._load_dual_signal(self.h.case.now)
            self.assertEqual(publish.call_count, 1)
            self.assertIs(self.trade._dual_force_owner_epochs, epochs)


class ReceiverStartupTests(unittest.IsolatedAsyncioTestCase):
    async def test_owner_policy_wakes_both_streams_and_reconciles_live_subscriptions(self):
        with tempfile.TemporaryDirectory() as root:
            market = DualMarket(['XUSDT', 'YUSDT'], Path(root)/'prices.json')
            market.set_signal_subscriptions(set())
            sockets = []
            class Connection:
                async def __aenter__(self):
                    socket = Socket()
                    sockets.append(socket)
                    return socket
                async def __aexit__(self, *args):
                    pass
            with patch.object(ticker_ws.websockets, 'connect', side_effect=lambda *a, **kw: Connection()), \
                    patch.object(ws_subscriptions, 'CONTROL_INTERVAL', 0.):
                task = asyncio.create_task(market._receive())
                try:
                    await eventually(lambda: len(market._subscription_controls) == 2)
                    market.set_signal_subscriptions({'XUSDT'})
                    await eventually(lambda: len(sockets) == 2 and all(s.requests for s in sockets), 2.)
                    self.assertEqual({s.requests[0]['params'][0] for s in sockets},
                                     {'xusdt@aggTrade', 'xusdt@bookTicker'})
                    market.set_signal_subscriptions({'YUSDT'})
                    await eventually(lambda: all(len(s.requests) == 3 for s in sockets))
                    self.assertTrue(all(s.requests[-1]['method'] == 'UNSUBSCRIBE' for s in sockets))
                    self.assertEqual(len(sockets), 2)
                    market._async_stop.set()
                    await asyncio.wait_for(task, 1)
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)

    async def test_all_dormant_shards_wait_without_network_or_serial_startup_delays(self):
        with tempfile.TemporaryDirectory() as root:
            market = DualMarket([f'X{i}USDT' for i in range(202)], Path(root)/'prices.json')
            market.set_signal_subscriptions(set())
            with patch.object(ticker_ws.websockets, 'connect') as connect, \
                    patch.object(market, '_startup_pause') as pause:
                task = asyncio.create_task(market._receive())
                try:
                    await eventually(lambda: len(market._subscription_controls) == 5)
                    self.assertTrue(all(not c.desired for f, g, c in market._subscription_controls))
                    connect.assert_not_called()
                    pause.assert_not_called()
                    market._async_stop.set()
                    await asyncio.wait_for(task, 1)
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
