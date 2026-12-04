"""Socket lifecycle, exact stream generations and read-only probe regression."""
import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import websockets
from websockets.exceptions import ConnectionClosedError

from collectors import ticker_ws, ws_diagnostics as diag, ws_stability_probe as probe
from v9711_live.execution import ws_market
from v9711_live.execution.ws_market import DualMarket


class DiagnosticsTests(unittest.IsolatedAsyncioTestCase):
    @patch.dict(diag.os.environ,{'V9711_WS_INGRESS_CLOCKS':'1'})
    async def test_exchange_generation_and_post_event_delay_are_separate(self):
        d=diag.ConnectionDiagnostics('aggTrade',1,'ws://local',True,1,probe.DummyState())
        d.epoch,d.anchor_ns=1000.,0
        d.quote_clock('XUSDT',1000001,1000000,1_458_000_000)
        row=d.snapshot()['market_clock_latest']
        self.assertEqual(row['transaction_to_event_ms'],1)
        self.assertEqual(row['event_to_app_ms'],1457)
        self.assertEqual(row['transaction_to_app_ms'],1458)
        d.quote_clock('XUSDT',1002900,1001450,2_905_000_000)
        current=d.snapshot()['market_clock_latest']
        self.assertEqual(current['transaction_to_event_ms'],1450)
        self.assertEqual(current['event_to_app_ms'],5)
        self.assertEqual(d.snapshot()['market_clock_worst_event_to_app']['event_to_app_ms'],1457)
        self.assertEqual(d.snapshot()['receive_clock_stage'],'application_recv_return')

    @patch.dict(diag.os.environ,{'V9711_WS_INGRESS_CLOCKS':'1'})
    async def test_frame_backlog_peak_is_observed_without_consuming_or_resizing_it(self):
        from collections import deque
        frames=deque(range(3000))
        assembler=SimpleNamespace(frames=frames,paused=True)
        state=probe.DummyState()
        d=diag.ConnectionDiagnostics('bookTicker',1,'ws://local',True,1,state)
        d.handshake(SimpleNamespace(recv_messages=assembler,remote_address=None,local_address=None,latency=0))
        d.wire(time.monotonic_ns())
        row=d.snapshot()
        self.assertEqual(row['pending_ws_frames'],3000)
        self.assertEqual(row['pending_ws_frames_peak'],3000)
        self.assertTrue(row['ws_reading_paused'])
        self.assertEqual(len(frames),3000)
        frames.clear()
        self.assertEqual(d.snapshot()['pending_ws_frames'],0)
        self.assertEqual(d.snapshot()['pending_ws_frames_peak'],3000)

    @patch.dict(diag.os.environ,{'V9711_WS_INGRESS_CLOCKS':'0'})
    async def test_optional_ingress_diagnostics_do_not_inspect_frames_when_disabled(self):
        class Frames:
            def __len__(self):
                raise AssertionError('normal receive must not inspect frame queue')
        d=diag.ConnectionDiagnostics('bookTicker',1,'ws://local',True,1,probe.DummyState())
        d.handshake(SimpleNamespace(recv_messages=SimpleNamespace(frames=Frames(),paused=True)))
        d.wire(time.monotonic_ns())
        row=d.snapshot()
        self.assertFalse(row['ingress_clocks_enabled'])
        self.assertIsNone(row['pending_ws_frames'])
        self.assertIsNone(row['market_clock_latest'])

    async def test_first_failure_and_revocation_precede_context_cleanup(self):
        state, observed, order = probe.DummyState(), [], []
        error = ConnectionClosedError(None, None)
        sock = SimpleNamespace(remote_address=('192.0.2.1',443), local_address=('10.0.0.1',12345), latency=.005)
        class Context:
            async def __aenter__(self): return sock
            async def __aexit__(self, *args):
                order.append('cleanup')
                self_case.assertTrue(state.errors)
                self_case.assertEqual(observed[-1]['phase'], 'DISCONNECTED')
        self_case = self
        def observer(row):
            observed.append(row)
            if row['phase'] == 'DISCONNECTED': order.append('failure')
        d = diag.ConnectionDiagnostics('bookTicker',1,'wss://example.invalid/public/ws',True,50,state,observer)
        with self.assertRaises(ConnectionClosedError), self.assertLogs(diag.LOG, level='WARNING'):
            async with diag.diagnosed_connection(lambda *a,**k: Context(), 'wss://example.invalid/', d):
                raise error
        self.assertEqual(order, ['failure','cleanup'])
        row = observed[-1]
        self.assertTrue(row['before_cleanup'])
        self.assertEqual(row['local'], ('10.0.0.1',12345))
        self.assertEqual(row['classification'], 'transport_closed')
        self.assertEqual(row['ping_rtt_ms'], 5.)

    async def test_raw_traffic_does_not_mark_valid_or_decided(self):
        state, rows = probe.DummyState(), []
        d = diag.ConnectionDiagnostics('bookTicker',1,'ws://local',True,1,state,rows.append)
        d.handshake(SimpleNamespace(remote_address=None, local_address=None, latency=0))
        d.wire(time.monotonic_ns())
        self.assertIsNotNone(d.last_wire_epoch)
        self.assertIsNone(d.last_valid_epoch)
        self.assertIsNone(d.snapshot()['last_decided_quote'])
        self.assertEqual(d.valid_count, 0)
        d.wire(d.last_wire_ns+10_000_000)
        self.assertEqual(d.max_wire_gap_ns, 10_000_000)
        self.assertEqual(d.snapshot()['connection_phase'], 'FIRST_RAW_MESSAGE')

    async def test_connect_constructor_failure_is_recorded(self):
        state, rows = probe.DummyState(), []
        d = diag.ConnectionDiagnostics('bookTicker',1,'ws://local',True,1,state,rows.append)
        def connect(*args, **kwargs):
            raise ValueError('invalid connection options')
        with self.assertRaises(ValueError), self.assertLogs(diag.LOG, level='WARNING'):
            async with diag.diagnosed_connection(connect,'ws://local/public/ws',d):
                self.fail('connection must fail before entering')
        self.assertEqual(rows[-1]['phase'], 'DISCONNECTED')
        self.assertEqual(rows[-1]['endpoint'], 'ws://local/public/ws')
        self.assertTrue(d.invalidated)

    async def test_first_signature_has_traceback_and_reconnect_ids_differ(self):
        traces, rows = set(), []
        ds = [diag.ConnectionDiagnostics('bookTicker',1,'ws://local',True,1,probe.DummyState(),rows.append,traces) for _ in range(2)]
        with patch.object(diag.LOG, 'warning') as log:
            for d in ds: d.failure(ConnectionResetError('reset'))
        self.assertIsNotNone(log.call_args_list[0].kwargs['exc_info'])
        self.assertIsNone(log.call_args_list[1].kwargs['exc_info'])
        self.assertNotEqual(ds[0].connection_id, ds[1].connection_id)

    async def test_connect_limiter_bounds_concurrency_and_spacing(self):
        limiter, starts, active = diag.ConnectLimiter(2,.02), [], [0,0]
        async def connect():
            async with limiter.attempt():
                starts.append(time.perf_counter())
                active[0] += 1
                active[1] = max(active)
                await asyncio.sleep(.04)
                active[0] -= 1
        await asyncio.gather(*(connect() for _ in range(4)))
        self.assertLessEqual(active[1],2)
        self.assertTrue(all(b-a >= .018 for a,b in zip(starts,starts[1:])))

    async def test_subscribe_ack_not_business_readiness(self):
        stop, state, rows = asyncio.Event(), probe.DummyState(), []
        class Socket:
            async def send(self, data): pass
            async def recv(self):
                stop.set()
                return json.dumps(dict(id=1,result=None))
        class Context:
            async def __aenter__(self): return Socket()
            async def __aexit__(self,*a): pass
        with patch.object(ticker_ws.websockets,'connect',return_value=Context()):
            await ticker_ws.consume_group(['XUSDT'],state,base=ticker_ws.BOOK_SUBSCRIBE_WS_BASE,
                ping_interval=30,ping_timeout=20,read_timeout=None,reconnect_before=None,
                stop=stop,group_index=1,stream_kind='bookTicker',subscribe=True,diagnostic_observer=rows.append)
        ack = next(row for row in rows if row['phase']=='SUBSCRIBE_ACK')
        self.assertIsNone(ack['last_valid_quote'])
        self.assertEqual(state.valid,0)


class ReceiverSupervisorTests(unittest.IsolatedAsyncioTestCase):
    async def test_hung_startup_releases_other_groups_and_stops_cleanly(self):
        with tempfile.TemporaryDirectory() as directory:
            market = DualMarket(['XUSDT'],Path(directory)/'price.json')
            calls, cancelled = [], []
            async def consume(group,state,**kw):
                calls.append(kw['stream_kind'])
                try:
                    if kw['stream_kind']=='aggTrade':
                        kw['startup_done'].set()
                        kw['stop'].set()
                    await asyncio.Event().wait()
                finally:
                    cancelled.append(kw['stream_kind'])
            with patch.object(ticker_ws,'consume_group',side_effect=consume), \
                 patch.object(ws_market,'RECEIVER_STARTUP_TIMEOUT',.02), \
                 patch.object(market,'_startup_pause',new_callable=AsyncMock), \
                 self.assertLogs(ws_market.LOG,level='ERROR'):
                await asyncio.wait_for(market._receive(),1)
            self.assertEqual(calls,['bookTicker','aggTrade'])
            self.assertIn('bookTicker',cancelled)
            self.assertIn('receiver_task_failure',market.book.errors[1])

    async def test_unexpected_receiver_exit_is_independently_restarted(self):
        with tempfile.TemporaryDirectory() as directory:
            market = DualMarket(['XUSDT'],Path(directory)/'p.json')
            market._async_stop = asyncio.Event()
            market._connect_limiter = diag.ConnectLimiter()
            calls, startup = [], asyncio.Event()
            async def consume(group,state,**kw):
                calls.append(1)
                if len(calls)==1: raise RuntimeError('receiver crash')
                kw['startup_done'].set()
                kw['stop'].set()
            async def no_backoff(*a): pass
            with patch.object(ticker_ws,'consume_group',side_effect=consume), \
                 patch.object(ws_market.asyncio,'sleep',side_effect=no_backoff), \
                 self.assertLogs(ws_market.LOG,level='ERROR'):
                await market._supervise_receiver(market.book,'bookTicker',ticker_ws.BOOK_SUBSCRIBE_WS_BASE,True,1,['XUSDT'],startup)
            self.assertEqual(len(calls),2)
            self.assertTrue(startup.is_set())
            self.assertIn('receiver_task_failure',market.book.errors[1])


class ProbeTests(unittest.IsolatedAsyncioTestCase):
    async def test_both_modes_use_local_real_sockets_ack_data_and_stop(self):
        for mode in ('raw','consumer'):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory:
                symbols = Path(directory)/'symbols.txt'
                symbols.write_text('XUSDT\nYUSDT\n')
                sent, rows = [], []
                async def handler(ws):
                    sub=json.loads(await ws.recv())
                    sent.append(sub)
                    await ws.send(json.dumps(dict(id=sub['id'],result=None)))
                    now=int(time.time()*1000)
                    await ws.send(json.dumps(dict(e='bookTicker',s='XUSDT',b='1',B='2',u=1,E=now,T=now)))
                    await ws.wait_closed()
                async with websockets.serve(handler,'127.0.0.1',0) as server:
                    port=server.sockets[0].getsockname()[1]
                    args=SimpleNamespace(symbols_file=symbols,group_size=2,group_count=1,start_group=1,
                        endpoint=f'ws://127.0.0.1:{port}/public/ws',stream='bookTicker',mode=mode,subscribe_mode='subscribe',
                        peer_ip=None,seconds=.15,ping_interval=30,ping_timeout=20,resolve_only=False)
                    with patch.object(probe,'emit',side_effect=lambda **row: rows.append(row)):
                        await probe.run(args)
                self.assertEqual(len(sent),1)
                self.assertEqual(sent[0]['params'],['xusdt@bookTicker','yusdt@bookTicker'])
                summary=rows[-1]
                self.assertEqual(summary['phase'],'SUMMARY')
                per_ip=summary['groups'][0]['per_ip']['127.0.0.1']
                self.assertEqual(per_ip['disconnects'],0)
                self.assertEqual(per_ip['requested_stops'],1)
                self.assertEqual(per_ip['valid_messages'],1)
                self.assertEqual(per_ip['subscription_success_rate'],1)
                self.assertTrue(any(row.get('local') and row['phase']=='HANDSHAKE_COMPLETE' for row in rows))

    async def test_groups_repeat_exact_disjoint_symbols_and_peer_keeps_sni(self):
        symbols=[f'S{i:03}USDT' for i in range(150)]
        self.assertEqual(probe.build_groups(symbols,50,2,2),[symbols[50:100],symbols[100:150]])
        with self.assertRaises(ValueError): probe.build_groups(symbols,50,4)
        options=probe.connection_options('wss://fstream.binance.com/public/ws','192.0.2.1')
        self.assertEqual(options,dict(host='192.0.2.1',server_hostname='fstream.binance.com'))
        self.assertNotIn('ssl',options)  # Library uses normal certificate verification.

    async def test_negative_delay_is_labeled_and_samples_bounded(self):
        state=probe.DummyState()
        for _ in range(5000): state.observe('XUSDT',int(time.time()*1000)+1000)
        self.assertEqual(state.negative_delays,5000)
        self.assertEqual(len(state.delays),4096)
        state.subscribe_mode = 'url'
        state.per_ip['192.0.2.1'] = dict(attempts=1, disconnects=0, requested_stops=1,
            acknowledged=0, errors={}, lifetimes=[1.], delay_sample=[],
            valid_messages=1, negative_delay_count=0)
        self.assertIsNone(state.summary(1)['192.0.2.1']['subscription_success_rate'])


class ClassificationTests(unittest.TestCase):
    def test_errors_are_distinguished(self):
        self.assertEqual(diag.classify_exception(BufferError(),'PROCESSING'),'local_overload')
        self.assertEqual(diag.classify_exception(ValueError('subscription error'),'PARSING'),'subscribe_error')
        self.assertEqual(diag.classify_exception(TimeoutError(),'CONNECTING'),'connect_timeout')
        self.assertEqual(diag.classify_exception(ValueError('bug'),'PROCESSING'),'local_processing_error')
        self.assertEqual(diag.classify_exception(ConnectionClosedError(None,None),'RECEIVING'),'transport_closed')


if __name__=='__main__': unittest.main()
