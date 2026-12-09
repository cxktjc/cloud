"""Real loopback TCP/WS; no broker, account, strategy or production state writes."""
import asyncio
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

import websockets
from collectors import depth_relay as sender, depth_wire as wire
from v9711_live.execution.depth_relay import DepthRelayServer
from v9711_live.execution.ws_market import DualMarket

SECRET = b'offline-test-relay-secret-32-bytes!!'


def event(symbol='XUSDT', bid='1.01', ask='1.03', u=1, *, age_ms=0):
    now = int(time.time()*1000)-age_ms
    return dict(e='depthUpdate', s=symbol, st=1, E=now, T=now, U=u, u=u, pu=u-1,
                b=[[bid,'2']], a=[[ask,'3']])


def quote(symbol='XUSDT', bid='1.01', u=1, group=1, epoch=1, age_ms=0):
    now = time.time_ns()//1000
    return dict(wire.depth5_quote(event(symbol,bid,u=u,age_ms=age_ms),{symbol},group,epoch,now),x=now)


class ProtocolTests(unittest.TestCase):
    def test_sender_filters_adjacent_non_drop_and_forwards_drop_over_point_one_percent(self):
        publisher = sender.Publisher([['XUSDT']], shards=1)
        channel = publisher.channels[0]
        class Queue:
            def __init__(self):
                self.rows = []
            def put_nowait(self, row):
                self.rows.append(row)
            def qsize(self):
                return len(self.rows)
        channel.queue = Queue()
        def row(bid, update):
            return dict(t='q', g=1, s='XUSDT', b=str(bid), B='2', a=str(bid*1.01), A='3', u=update)
        self.assertTrue(publisher.publish_depth_quote(row(100., 1)))
        self.assertFalse(publisher.publish_depth_quote(row(99.95, 2)))
        self.assertTrue(publisher.publish_depth_quote(row(99.8, 3)))
        self.assertEqual([item['u'] for item in channel.queue.rows], [1, 2])
        self.assertEqual(channel.counts['depth_filtered'], 1)
        self.assertEqual(channel.counts['depth_drop_forwarded'], 1)

    def test_sender_forwards_invalid_book_and_resets_baseline_on_reconnect(self):
        publisher = sender.Publisher([['XUSDT']], shards=1)
        channel = publisher.channels[0]
        class Queue:
            def __init__(self): self.rows = []
            def put_nowait(self, row): self.rows.append(row)
            def qsize(self): return len(self.rows)
        channel.queue = Queue()
        def row(bid, bqty='2', update=1):
            return dict(t='q', g=1, s='XUSDT', b=str(bid), B=bqty, a='102', A='3', u=update)
        publisher.publish_depth_quote(row(100.))
        self.assertTrue(publisher.publish_depth_quote(row(0., '0', 2)))
        self.assertTrue(publisher.publish_depth_quote(row(100., update=3)))
        publisher.group_connected(1)
        self.assertIsNone(publisher._last_depth_bid.get('XUSDT'))
        self.assertTrue(publisher.publish_depth_quote(row(100.)))
        self.assertEqual(channel.counts['depth_invalid_forwarded'], 1)
        self.assertEqual(channel.counts['depth_baseline_forwarded'], 3)

    def test_bookticker_filter_uses_its_own_baseline_and_shared_relay_sequence(self):
        publisher = sender.Publisher([['XUSDT']], shards=1)
        channel = publisher.channels[0]
        class Queue:
            def __init__(self): self.rows = []
            def put_nowait(self, row): self.rows.append(row)
            def qsize(self): return len(self.rows)
        channel.queue = Queue()
        def row(source_bid, exchange_u):
            return dict(t='q', g=1, epoch=1, s='XUSDT', u=exchange_u, E=1, T=1,
                        b=str(source_bid), B='2', a=str(source_bid*1.01), A='3', r=1)
        publisher.publish_depth_quote(row(100., 500))
        self.assertTrue(publisher.publish_bookticker(row(200., 1)))
        self.assertFalse(publisher.publish_bookticker(row(199.9, 2)))
        self.assertTrue(publisher.publish_bookticker(row(199.7, 3)))
        self.assertEqual([item['u'] for item in channel.queue.rows], [1, 2, 3])
        self.assertEqual([item['b'] for item in channel.queue.rows], ['100.0', '200.0', '199.7'])
        publisher.reset_bookticker_baseline(['XUSDT'])
        self.assertTrue(publisher.publish_bookticker(row(199.6, 4)))
        self.assertEqual(channel.queue.rows[-1]['u'], 4)
        counts = channel.counts
        self.assertEqual(counts['bookticker_baseline_forwarded']+
                         counts['bookticker_drop_forwarded'], 3)
        self.assertEqual(counts['bookticker_filtered'], 1)

    def test_bookticker_ipc_maps_135_symbol_group_to_depth_relay_group(self):
        publisher = sender.Publisher([['XUSDT'], ['YUSDT']], shards=1)
        publisher.configure_bookticker_groups([['XUSDT', 'YUSDT']])
        publisher.generation.update({1: 4, 2: 7})
        channel = publisher.channels[0]
        class Queue:
            def __init__(self): self.rows = []
            def put_nowait(self, row): self.rows.append(row)
            def qsize(self): return len(self.rows)
        channel.queue = Queue()
        async def check():
            reader = asyncio.StreamReader()
            writer = Mock()
            writer.get_extra_info.return_value = ('127.0.0.1', 1)
            writer.wait_closed = AsyncMock()
            reader.feed_data(wire.encode(dict(t='q', g=1, s='YUSDT', u=1, epoch=0,
                E=int(time.time()*1000), T=int(time.time()*1000), b='2', B='1', a='2.1', A='1',
                r=time.time_ns()//1000))+b'\n')
            reader.feed_eof()
            await publisher._handle_bookticker_ipc(reader, writer)
        asyncio.run(check())
        forwarded = channel.queue.rows[0]
        self.assertEqual((forwarded['g'], forwarded['epoch'], forwarded['u']), (2, 7, 1))

    def test_bookticker_ipc_reset_control_clears_only_its_135_symbol_group(self):
        publisher = sender.Publisher([['XUSDT', 'YUSDT']], shards=1)
        publisher.configure_bookticker_groups([['XUSDT'], ['YUSDT']])
        publisher._last_bookticker_bid.update(XUSDT=10., YUSDT=20.)
        async def check():
            reader = asyncio.StreamReader()
            writer = Mock()
            writer.get_extra_info.return_value = ('127.0.0.1', 1)
            writer.wait_closed = AsyncMock()
            reader.feed_data(wire.encode(dict(t='reset', g=1))+b'\n')
            reader.feed_eof()
            await publisher._handle_bookticker_ipc(reader, writer)
        asyncio.run(check())
        self.assertNotIn('XUSDT', publisher._last_bookticker_bid)
        self.assertEqual(publisher._last_bookticker_bid['YUSDT'], 20.)

    def test_public_destination_and_exact_source_ip_policy(self):
        for host in ('43.128.252.22','43.165.186.215','10.7.0.16','127.0.0.1','::1'):
            self.assertTrue(wire.relay_address(host),host)
        for host in ('0.0.0.0','::','224.0.0.1','255.255.255.255','fe80::1','example.com'):
            self.assertFalse(wire.relay_address(host),host)
        allowed=wire.peer_addresses('43.165.186.215,43.165.186.215')
        self.assertEqual(allowed,frozenset(('43.165.186.215',)))
        self.assertTrue(wire.peer_permitted('43.165.186.215',allowed))
        for host in ('43.165.186.216','10.7.0.9','127.0.0.1'):
            self.assertFalse(wire.peer_permitted(host,allowed),host)
        self.assertTrue(wire.peer_permitted('10.7.0.9',frozenset()))
        self.assertFalse(wire.peer_permitted('43.165.186.215',frozenset()))
        for host in ('0.0.0.0','43.165.186.215/32','example.com'):
            with self.assertRaises(ValueError):
                wire.peer_addresses([host])

    def test_sender_cli_accepts_public_target_without_changing_subscription_or_defaults(self):
        with patch('sys.argv',['depth_relay','--target','43.128.252.22']), \
             patch.object(sender,'run',new_callable=AsyncMock) as run, \
             patch.object(sender.logging,'basicConfig'):
            self.assertEqual(sender.main(),0)
        args=run.await_args.args[0]
        self.assertEqual((args.target,args.port,args.group_size,args.shards),('43.128.252.22',18765,50,2))

    def test_bookticker_cli_runs_as_independent_local_ipc_producer(self):
        with patch('sys.argv',['depth_relay','--source','bookticker']), \
             patch.object(sender,'run_bookticker',new_callable=AsyncMock) as run, \
             patch.object(sender.logging,'basicConfig'):
            self.assertEqual(sender.main(),0)
        args=run.await_args.args[0]
        self.assertEqual((args.source,args.ipc_host,args.ipc_port,args.bookticker_group_size),
                         ('bookticker','127.0.0.1',18766,135))

    def test_probe_cli_accepts_explicit_public_source(self):
        from scripts import probe_depth_relay as probe
        with patch('sys.argv',['probe_depth_relay','--allow-peer','43.165.186.215']), \
             patch.object(probe,'run',new_callable=AsyncMock) as run, \
             patch.object(probe.logging,'basicConfig'):
            self.assertEqual(probe.main(),0)
        self.assertEqual(run.await_args.args[0].allow_peer,['43.165.186.215'])

    def test_depth5_selects_best_positive_levels_and_preserves_decimal_text(self):
        data = event()
        data['b'] = [['1.000000','4'],['1.020000','0'],['1.010000','7']]
        data['a'] = [['1.050000','3'],['1.030000','8']]
        row = wire.depth5_quote(data,{'XUSDT'},1,1,time.time_ns()//1000)
        self.assertEqual((row['b'],row['B'],row['a'],row['A']),('1.010000','7','1.030000','8'))

    def test_depth5_price_selection_does_not_gate_on_display_quantity(self):
        data = event()
        data['b'] = [['1.02','0']]
        row = wire.depth5_quote(data, {'XUSDT'}, 1, 1, time.time_ns()//1000)
        self.assertEqual((row['b'], row['B']), ('1.02', '0'))

    def test_wrong_stream_type_or_um_universe_cannot_become_bid0(self):
        self.assertIsNone(wire.depth5_quote(dict(event(),st=2),{'XUSDT'},1,1,1))
        with self.assertRaisesRegex(ValueError,'subscription'):
            wire.depth5_quote(dict(stream='xusdt@depth@100ms',data=event()),{'XUSDT'},1,1,1)
        with self.assertRaises(ValueError):
            wire.depth5_quote(dict(event(),b=[['nan','2']]),{'XUSDT'},1,1,1)

    def test_empty_book_is_forwarded_as_invalidation(self):
        row=wire.depth5_quote(dict(event(),a=[]),{'XUSDT'},1,1,1)
        self.assertEqual((row['B'],row['a']),('0','0'))

    def test_frame_mac_covers_payload_and_connection_nonce(self):
        hello=dict(v=1,session='s'*32,shard=0,shards=1,groups='hash')
        proof,key=wire.keys(SECRET,'a'*64,hello)
        _,other=wire.keys(SECRET,'b'*64,hello)
        self.assertNotEqual(key,bytes.fromhex(proof))
        raw=wire.frame(dict(t='ping',seq=1),key)
        self.assertEqual(wire.unframe(raw,key)['seq'],1)
        for damaged, used_key in ((raw.replace(b'ping',b'pong'),key),(raw,other)):
            with self.assertRaisesRegex(ValueError,'authentication'):
                wire.unframe(damaged,used_key)


class ReceiverTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.market=DualMarket(['XUSDT','YUSDT'],Path(self.temp.name)/'unused.json',book_group_size=1)
        self.receiver=DepthRelayServer(self.market,host='127.0.0.1',port=0,secret=SECRET,shards=2)
        self.states,self.last_u={},{}
        self.apply(dict(t='state',g=1,epoch=1,up=True))

    def apply(self,row):
        self.receiver.apply(row,(1,),self.states,self.last_u,time.monotonic_ns(),time.time_ns()//1000)

    def drain(self):
        rows=[]
        while not self.market.events.empty():
            self.market.decide(self.market.events.get_nowait(),lambda row:rows.append(row))
        return rows

    def test_quote_reaches_existing_or_admission_and_ask_is_retained(self):
        self.market.group_connected(1)
        self.market.update('XUSDT','1.04',int(time.time()*1000))
        self.apply(quote())
        self.drain()
        result=self.market.admission_quote('XUSDT')
        self.assertEqual((result['selected'],result['source']),(1.01,'bid0'))
        self.assertEqual(result['timing']['quote_origin'],'depth5_relay')
        self.assertEqual(self.market.book.latest_ingress['XUSDT'].ask,'1.03')
        self.assertEqual(self.market.prices(),{'XUSDT':1.04})
        self.assertEqual(self.market.send_quote('XUSDT')['selected'],1.01)

    def test_source_age_is_diagnostic_and_local_latency_is_honest(self):
        before=time.monotonic_ns()
        self.apply(quote(age_ms=110))
        self.drain()
        row=self.market.book.latest_ingress['XUSDT']
        self.assertGreaterEqual(row.received_ns,before)
        self.assertGreater(row.relay_timing[3],100000)
        clock=self.market._quote_clock()
        later=(clock[0]+.06,clock[1]+.06,clock[2]+60_000_000)
        with patch.object(self.market,'_quote_clock',return_value=later):
            self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.01)
            self.assertEqual(self.market.admission_quote('XUSDT')['selected'],1.01)

    def test_crossings_and_invalidation_are_ordered_without_latest_only_collapse(self):
        for i,bid in enumerate(('1.02','1.00','1.02'),1):
            self.apply(quote(bid=bid,u=i))
        rows=[row for row in self.drain() if row.source=='bid0']
        self.assertEqual([row.price for row in rows],['1.02','1.00','1.02'])
        self.apply(dict(quote(u=4),B='0'))
        self.drain()
        self.assertIsNone(self.market.send_quote('XUSDT')['bid0'])

    def test_duplicate_does_not_refresh_quote_and_reconnect_only_revokes_its_group(self):
        self.apply(quote())
        first=self.market.book.latest_ingress['XUSDT']
        self.apply(quote(bid='1.02'))
        self.assertIs(self.market.book.latest_ingress['XUSDT'],first)
        untouched=self.market.book.generation[2]
        self.apply(dict(t='state',g=1,epoch=1,up=False,reason='test EOF'))
        self.assertFalse(self.market.decide(first,lambda row:self.fail('old generation admitted')))
        self.apply(dict(t='state',g=1,epoch=2,up=True))
        self.apply(quote(epoch=2))
        self.assertGreater(self.market.book.latest_ingress['XUSDT'].generation,first.generation)
        self.assertEqual(self.market.book.generation[2],untouched)

    def test_future_wrong_group_and_bad_numeric_quotes_fail_closed_even_when_old(self):
        bad=[dict(quote(),r=time.time_ns()//1000+1000000),dict(quote(),s='YUSDT'),
             dict(quote(),b='nan'),dict(quote(age_ms=250),b='nan'),dict(quote(),epoch=2)]
        for row in bad:
            with self.subTest(row=row),self.assertRaises((ValueError,TimeoutError)):
                self.apply(row)
        self.assertNotIn('XUSDT',self.market.book.latest_ingress)

    def test_late_ordered_snapshot_updates_price_without_age_rejection(self):
        self.apply(quote(age_ms=110))
        self.drain()
        original=self.market.book.latest_ingress['XUSDT']
        generations=dict(self.market.book.generation)
        self.apply(quote(bid='1.00',age_ms=250,u=2))
        self.assertIsNot(self.market.book.latest_ingress['XUSDT'],original)
        self.assertEqual(self.market.book.generation,generations)
        self.assertEqual(self.receiver.counts['stale_received'],1)
        self.assertEqual(self.receiver.last_stale_quote['symbol'],'XUSDT')
        self.assertEqual(self.last_u['XUSDT'],(1,2))
        self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.00)
        self.assertEqual(self.market.admission_quote('XUSDT')['selected'],1.00)
        before=self.market.book.latest_ingress['XUSDT']
        self.apply(quote(bid='0.99',u=2))  # Replaying an update ID cannot rewrite price.
        self.assertIs(self.market.book.latest_ingress['XUSDT'],before)
        clock=self.market._quote_clock()
        later=(clock[0]+.06,clock[1]+.06,clock[2]+60_000_000)
        with patch.object(self.market,'_quote_clock',return_value=later):
            self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.00)
            self.assertEqual(self.market.admission_quote('XUSDT')['selected'],1.00)
        self.apply(quote(u=3))
        self.drain()
        self.assertEqual(self.market.send_quote('XUSDT')['bid0'],0.98)
        self.assertEqual(self.receiver.counts['quotes'],3)

    def test_old_quote_is_cached_without_revoking_other_symbols_on_the_same_shard(self):
        market=DualMarket(['XUSDT','YUSDT'],Path(self.temp.name)/'other.json')
        receiver=DepthRelayServer(market,host='127.0.0.1',secret=SECRET,shards=1)
        states,last_u={},{}
        def apply(row):
            receiver.apply(row,(1,),states,last_u,time.monotonic_ns(),time.time_ns()//1000)
        apply(dict(t='state',g=1,epoch=1,up=True))
        apply(quote('YUSDT'))
        before=dict(market.book.generation)
        apply(quote(age_ms=250))
        apply(quote('YUSDT',bid='1.02',u=2))
        while not market.events.empty():
            market.decide(market.events.get_nowait(),lambda row:None)
        self.assertEqual(market.book.generation,before)
        self.assertIn('XUSDT',market.book.latest_ingress)
        self.assertEqual(market.send_quote('XUSDT')['bid0'], 1.01)
        self.assertEqual(market.admission_quote('YUSDT')['selected'],1.02)
        self.assertEqual(receiver.counts['stale_received'],1)
        self.assertEqual(receiver.counts['quotes'],3)

    def test_negative_forward_estimate_is_exposed_as_a_clock_warning_without_clamping(self):
        now=time.time_ns()//1000
        row=dict(quote(),x=now+1000)
        self.receiver.apply(row,(1,),self.states,self.last_u,time.monotonic_ns(),now)
        metrics=self.receiver.metrics()
        self.assertEqual(metrics['forward_ms_p50'],-1.)
        self.assertTrue(metrics['forward_clock_warning'])
        self.assertEqual(metrics['negative_forward_delay'],1)
        self.assertIsNotNone(metrics['last_accepted_age_ms'])
        self.assertFalse(metrics['listening'])  # apply() alone has not bound any socket.

    def test_public_listener_or_missing_secret_is_refused(self):
        with self.assertRaises(ValueError):
            DepthRelayServer(self.market,host='0.0.0.0',secret=SECRET)
        with self.assertRaises(ValueError):
            DepthRelayServer(self.market,host='127.0.0.1',secret=b'weak')

    def test_trade_reads_exact_public_source_allowlist_from_environment(self):
        with patch.dict('os.environ',dict(V9711_DEPTH_RELAY_BIND='127.0.0.1',
                V9711_DEPTH_RELAY_PORT='0',V9711_DEPTH_RELAY_SHARDS='1',
                V9711_DEPTH_RELAY_ALLOWED_PEERS='43.165.186.215')), \
             patch.object(wire,'secret_from_env',return_value=SECRET):
            receiver=DepthRelayServer.configured(self.market)
        self.assertEqual(receiver.allowed_peers,frozenset(('43.165.186.215',)))
        self.assertEqual(receiver.metrics()['allowed_peers'],['43.165.186.215'])


async def until(predicate,timeout=3.):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(.001)


class SenderLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_connection_failures_identify_the_exact_handshake_stage_and_keep_retrying(self):
        challenge=dict(v=wire.VERSION,nonce='a'*64)
        for stage in ('TCP_CONNECT','CHALLENGE_READ','AUTH_WRITE','AUTH_ACK_READ','STREAMING'):
            with self.subTest(stage=stage):
                publisher=sender.Publisher([['XUSDT']],1)
                channel,stop=publisher.channels[0],asyncio.Event()
                reader,writer=Mock(),Mock()
                writer.drain=AsyncMock(side_effect=TimeoutError() if stage=='AUTH_WRITE' else None)
                writer.wait_closed=AsyncMock()
                async def read_forever(_):
                    await asyncio.Event().wait()
                reader.read=read_forever
                controls=[TimeoutError()] if stage=='CHALLENGE_READ' else [challenge,
                    TimeoutError() if stage=='AUTH_ACK_READ' else dict(ok=True)]
                async def backoff(_):
                    stop.set()  # Only end the test after the retry path has been entered.
                with patch.object(sender.asyncio,'open_connection',new_callable=AsyncMock) as connect, \
                     patch.object(wire,'tune_socket'), \
                     patch.object(wire,'read_control',new_callable=AsyncMock,side_effect=controls), \
                     patch.object(channel,'_send',new_callable=AsyncMock,side_effect=TimeoutError()), \
                     patch.object(sender.asyncio,'sleep',side_effect=backoff), \
                     self.assertLogs(sender.LOG,level='WARNING') as logs:
                    if stage=='TCP_CONNECT':
                        connect.side_effect=TimeoutError()
                    else:
                        connect.return_value=reader,writer
                    await channel.run('127.0.0.1',18765,SECRET,stop)
                text='\n'.join(logs.output)
                self.assertIn('stage='+stage,text)
                self.assertIn('target=127.0.0.1:18765',text)
                self.assertIn('error=TimeoutError()',text)
                self.assertEqual(channel.last_failure_phase,stage)
                self.assertEqual(channel.counts['disconnects'],1)
                self.assertIsNone(channel.queue)
                self.assertIsNone(channel.writer)

    async def run_supervisor(self, *, failure=None):
        args=SimpleNamespace(symbols_file=None,group_size=50,shards=1,secret_file=None,
                             target='127.0.0.1',port=18765)
        loop=asyncio.get_running_loop()
        callbacks,cleaned={},[]
        ready=asyncio.Event()
        real_wait_for=asyncio.wait_for
        async def fast_monitor(awaitable,timeout):
            return await real_wait_for(awaitable,.01 if timeout==5. else timeout)
        async def channel_run(channel,host,port,secret,stop):
            ready.set()
            if failure=='cancelled':
                asyncio.current_task().cancel()
                await asyncio.sleep(0)
            if failure=='exception':
                raise ValueError('offline supervisor failure')
            await stop.wait()
        async def collect(symbols,publisher,group,stop,limiter,*,startup_done):
            startup_done.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaned.append(group)
        with patch.object(sender,'load_symbols',return_value=['XUSDT']), \
             patch.object(wire,'secret_from_env',return_value=SECRET), \
             patch.object(loop,'add_signal_handler',side_effect=lambda sig,fn,*a:callbacks.update({sig:(fn,a)})), \
             patch.object(sender.PushChannel,'run',channel_run), \
             patch.object(sender,'collect_group',collect), \
             patch.object(sender.asyncio,'wait_for',side_effect=fast_monitor), \
             self.assertLogs(sender.LOG,level='INFO') as logs:
            task=asyncio.create_task(sender.run(args))
            try:
                await ready.wait()
                if failure is None:
                    await until(lambda:bool(cleaned) or bool(callbacks))
                    fn,values=callbacks[sender.signal.SIGTERM]
                    fn(*values)
                    await real_wait_for(task,1.)
                else:
                    expected='cancelled unexpectedly' if failure=='cancelled' else 'failed'
                    with self.assertRaisesRegex(RuntimeError,'depth-relay-shard-0 '+expected):
                        await real_wait_for(task,1.)
            finally:
                task.cancel()
                await asyncio.gather(task,return_exceptions=True)
        self.assertEqual(cleaned,[1])
        return '\n'.join(logs.output)

    async def test_sigterm_explains_shutdown_before_collectors_are_cancelled(self):
        text=await self.run_supervisor()
        self.assertIn('stop requested reason=signal:SIGTERM',text)
        self.assertIn('stopping reason=signal:SIGTERM',text)
        self.assertIn('stopped reason=signal:SIGTERM',text)
        self.assertNotIn('fatal error',text)

    async def test_unexpected_worker_exception_is_logged_with_task_and_original_cause(self):
        text=await self.run_supervisor(failure='exception')
        self.assertIn('depth-relay-shard-0 failed',text)
        self.assertIn('offline supervisor failure',text)
        self.assertIn('stopping reason=unhandled_exception:RuntimeError',text)

    async def test_cancelled_worker_cannot_silently_leave_the_relay_partially_alive(self):
        text=await self.run_supervisor(failure='cancelled')
        self.assertIn('depth-relay-shard-0 cancelled unexpectedly',text)
        self.assertIn('fatal error',text)


class SocketTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.market=DualMarket(['XUSDT'],Path(self.temp.name)/'unused.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=SECRET,shards=1))
        self.stop=asyncio.Event()
        self.server=self.market.depth_relay
        self.server_task=asyncio.create_task(self.server.run(self.stop))
        await asyncio.wait_for(self.server.ready.wait(),1.)
        self.tasks=[]

    async def asyncTearDown(self):
        self.stop.set()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks,return_exceptions=True)
        await asyncio.wait_for(self.server_task,2.)
        self.assertFalse(self.server.clients)

    async def connect(self,secret=SECRET,*,session='a'*32,shard=0,server=None,group_hash=None):
        server=self.server if server is None else server
        reader,writer=await asyncio.open_connection('127.0.0.1',server.port,limit=wire.LIMIT)
        challenge=await wire.read_control(reader)
        hello=dict(v=1,session=session,shard=shard,shards=server.shards,
                   groups=server.group_hash if group_hash is None else group_hash)
        proof,key=wire.keys(secret,challenge['nonce'],hello)
        writer.write(wire.encode(dict(hello=hello,proof=proof))+b'\n')
        await writer.drain()
        return reader,writer,key

    async def test_depth_and_filtered_bookticker_share_existing_relay_format(self):
        publisher=sender.Publisher([['XUSDT']],1)
        channel=publisher.channels[0]
        self.tasks.append(asyncio.create_task(channel.run('127.0.0.1',self.server.port,SECRET,self.stop)))
        await until(lambda:channel.phase=='STREAMING' and channel.queue is not None)
        publisher.group_connected(1)
        await until(lambda:self.server.counts['upstream_up']==1)
        row=lambda bid,update:dict(t='q',g=1,epoch=publisher.generation[1],s='XUSDT',u=update,
            E=int(time.time()*1000),T=int(time.time()*1000),b=str(bid),B='2',a=str(bid*1.01),A='3',
            r=time.time_ns()//1000)
        publisher.publish_depth_quote(row(100.,101))
        publisher.publish_bookticker(row(50.,1))
        publisher.publish_bookticker(row(49.98,2))
        publisher.publish_bookticker(row(49.9,3))
        await until(lambda:self.server.counts['quotes']==3)
        self.assertEqual(self.server.counts['accepted'],3)
        self.assertEqual(self.server.counts['duplicate_or_old'],0)
        queued=[]
        while not self.market.events.empty():
            tick=self.market.events.get_nowait()
            if tick is not None:
                queued.append(tick.price)
        self.assertEqual(queued,['100.0','50.0','49.9'])
        self.assertEqual(publisher.channels[0].counts['bookticker_filtered'],1)

    async def test_authenticated_same_session_reconnect_replaces_open_socket_and_fences_old_quotes(self):
        reader,writer,key=await self.connect()
        self.assertTrue((await wire.read_control(reader))['ok'])
        old_task=self.server.active[0]
        for row in (dict(t='state',g=1,epoch=1,up=True,seq=1),dict(quote(u=99),seq=2)):
            writer.write(wire.frame(row,key))
        await writer.drain()
        await until(lambda:self.server.counts['quotes']==1)
        old_quote=self.market.book.latest_ingress['XUSDT']

        # Keep the first socket open: recovery must not wait for its buffered EOF.
        newer,latest,new_key=await self.connect()
        self.assertTrue((await wire.read_control(newer))['ok'])
        replacement=self.server.active[0]
        self.assertIsNot(replacement,old_task)
        await until(old_task.done)
        self.assertIs(self.server.active[0],replacement)
        self.assertFalse(self.market.decide(old_quote,lambda row:self.fail('revoked quote admitted')))
        self.assertIsNone(self.market.send_quote('XUSDT')['bid0'])
        self.assertEqual(await asyncio.wait_for(reader.read(1),1.),b'')
        for row in (dict(t='state',g=1,epoch=1,up=True,seq=1),dict(quote(bid='1.00'),seq=2)):
            latest.write(wire.frame(row,new_key))
        await latest.drain()
        await until(lambda:self.server.counts['quotes']==3)
        self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.)
        self.assertEqual(self.server.counts['reconnect_handoffs'],1)
        self.assertEqual(self.server.counts['handshake_rejected'],0)
        metrics=self.server.metrics()
        self.assertEqual(metrics['active_shards'],[0])
        self.assertEqual(metrics['channels'][0]['phase'],'waiting_frame')
        self.assertIsInstance(metrics['channels'][0]['stream_buffer_bytes'],int)
        self.assertEqual(metrics['last_reconnect']['session'],'a'*32)
        for sock in (writer,latest):
            sock.close()
            await sock.wait_closed()
        await until(lambda:not self.server.active)

    async def test_buffered_relay_burst_yields_by_time_without_skipping_frames(self):
        reader,writer,key=await self.connect()
        self.assertTrue((await wire.read_control(reader))['ok'])
        seen,scheduled_at=[],[]
        clock=[time.monotonic()]
        original=self.server.apply
        def apply(row,*args):
            result=original(row,*args)
            seen.append(row['seq'])
            clock[0]+=.002
            if len(seen)==1:
                asyncio.get_running_loop().call_soon(lambda:scheduled_at.append(len(seen)))
            return result
        fake_time=SimpleNamespace(time=time.time,time_ns=time.time_ns,
            monotonic=lambda:clock[0],perf_counter=lambda:clock[0],monotonic_ns=time.monotonic_ns)
        rows=[dict(t='state',g=1,epoch=1,up=True,seq=1)]+[
            dict(quote(u=i,bid='1.00' if i%2 else '1.02'),seq=i+1) for i in range(1,129)]
        with patch('v9711_live.execution.depth_relay.time',fake_time), \
             patch.object(self.server,'apply',side_effect=apply):
            writer.write(b''.join(wire.frame(row,key) for row in rows))
            await writer.drain()
            await until(lambda:len(seen)==len(rows))
        self.assertEqual(seen,list(range(1,130)))
        self.assertEqual(scheduled_at,[1])
        self.assertEqual(self.server.counts['quotes'],128)
        prices=[]
        while not self.market.events.empty():
            self.market.decide(self.market.events.get_nowait(),lambda row:prices.append(float(row.price)))
        self.assertEqual(prices,[1. if i%2 else 1.02 for i in range(1,129)])
        writer.close()
        await writer.wait_closed()

    async def test_untrusted_or_different_session_cannot_replace_authenticated_owner(self):
        reader,writer,key=await self.connect()
        self.assertTrue((await wire.read_control(reader))['ok'])
        owner=self.server.active[0]
        generations=dict(self.market.book.generation)
        for args in (dict(session='b'*32),dict(secret=b'wrong-secret-for-offline-tests!!!!!'),
                     dict(group_hash='incorrect-group-fingerprint')):
            with self.subTest(args=args):
                rejected,sock,_=await self.connect(**args)
                self.assertEqual(await asyncio.wait_for(rejected.read(1),1.),b'')
                sock.close()
                await sock.wait_closed()
                self.assertIs(self.server.active[0],owner)
                self.assertEqual(self.market.book.generation,generations)
        self.assertEqual(self.server.counts['handshake_rejected'],3)
        writer.close()
        await writer.wait_closed()
        await until(lambda:not self.server.active)
        newer,sock,_=await self.connect(session='b'*32)
        self.assertTrue((await wire.read_control(newer))['ok'])
        sock.close()
        await sock.wait_closed()

    async def test_repeated_handoffs_do_not_let_retired_cleanup_remove_new_owner(self):
        sockets=[]
        retired=[]
        for _ in range(4):
            reader,writer,_=await self.connect()
            sockets.append(writer)
            self.assertTrue((await wire.read_control(reader))['ok'])
            retired.append(self.server.active[0])
        await until(lambda:all(task.done() for task in retired[:-1]))
        self.assertIs(self.server.active[0],retired[-1])
        self.assertEqual(self.server.counts['reconnect_handoffs'],3)
        self.assertEqual(len(self.server._connections),1)
        for writer in sockets:
            writer.close()
            await writer.wait_closed()

    async def test_handoff_of_one_shard_preserves_other_shard_and_direct_feeds(self):
        market=DualMarket(['XUSDT']+[f'Z{i:02}USDT' for i in range(50)],
            Path(self.temp.name)/'two-shards.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=SECRET,shards=2))
        server,stop=market.depth_relay,asyncio.Event()
        runner=asyncio.create_task(server.run(stop))
        sockets=[]
        try:
            await asyncio.wait_for(server.ready.wait(),1.)
            for shard in (0,1):
                reader,writer,key=await self.connect(shard=shard,server=server)
                sockets.append(writer)
                self.assertTrue((await wire.read_control(reader))['ok'])
                writer.write(wire.frame(dict(t='state',g=shard+1,epoch=1,up=True,seq=1),key))
                await writer.drain()
            await until(lambda:server.counts['upstream_up']==2)
            other=server.active[1]
            other_generation=market.book.generation[2]
            market.group_connected(1)
            market.direct_book.group_connected(1)
            market.update('XUSDT','1.04',int(time.time()*1000))
            market.update_direct_book('XUSDT','1.02','2',int(time.time()*1000),1)
            direct_generation=dict(market.direct_book.generation)
            reader,writer,_=await self.connect(shard=0,server=server)
            sockets.append(writer)
            self.assertTrue((await wire.read_control(reader))['ok'])
            self.assertIs(server.active[1],other)
            self.assertEqual(market.book.generation[2],other_generation)
            self.assertEqual(market.direct_book.generation,direct_generation)
            self.assertEqual(market.send_quote('XUSDT')['tick'],1.04)
            self.assertEqual(market.send_quote('XUSDT')['bid0'],1.02)
        finally:
            for writer in sockets:
                writer.close()
                await writer.wait_closed()
            stop.set()
            await asyncio.wait_for(runner,2.)
        self.assertFalse(server.clients)
        self.assertFalse(server._connections)

    async def test_public_ingress_still_requires_exact_peer_and_valid_mac_before_market_changes(self):
        # Simulate the public source address seen after the CVM public-to-private mapping.
        # Real authentication/frame parsing/owner ingestion runs; no public socket is opened.
        for peer,secret,allowed in (('43.165.186.215',SECRET,True),
                                   ('43.165.186.216',SECRET,False),
                                   ('43.165.186.215',b'wrong-secret-for-offline-tests!!!!!',False)):
            with self.subTest(peer=peer,allowed=allowed):
                receiver=DepthRelayServer(self.market,host='127.0.0.1',secret=SECRET,shards=1,
                    allowed_peers=['43.165.186.215'])
                hello=dict(v=1,session='a'*32,shard=0,shards=1,groups=receiver.group_hash)
                proof,key=wire.keys(secret,'b'*64,hello)
                reader,writer=asyncio.StreamReader(),Mock()
                writer.get_extra_info.side_effect=lambda name:(peer,12345) if name=='peername' else None
                writer.drain,writer.wait_closed=AsyncMock(),AsyncMock()
                reader.feed_data(wire.encode(dict(hello=hello,proof=proof))+b'\n')
                reader.feed_data(wire.frame(dict(t='state',g=1,epoch=1,up=True,seq=1),key))
                reader.feed_data(wire.frame(dict(quote(),seq=2),key))
                reader.feed_eof()
                original=dict(self.market.book.generation)
                with patch('v9711_live.execution.depth_relay.uuid.uuid4',return_value=SimpleNamespace(hex='b'*32)), \
                     self.assertLogs('v9711.ws_direct.depth_relay',level='WARNING'):
                    await receiver.handle(reader,writer)
                self.assertFalse(receiver.active)
                self.assertFalse(receiver.clients)
                self.assertEqual(receiver.counts['quotes'],int(allowed))
                if allowed:
                    self.assertEqual(receiver.counts['connections'],1)
                    self.assertEqual(self.market.book.latest_ingress['XUSDT'].ask,'1.03')
                else:
                    self.assertEqual(self.market.book.generation,original)
                    self.assertEqual(receiver.counts['connections'],0)

    async def test_actual_binance_ws_parser_to_tcp_to_owner_pipeline(self):
        publisher=sender.Publisher(self.market.book.groups,1)
        channel=publisher.channels[0]
        self.tasks.append(asyncio.create_task(channel.run('127.0.0.1',self.server.port,SECRET,self.stop)))
        await until(lambda:channel.phase=='STREAMING' and channel.queue is not None)
        publisher.group_connected(1)
        requests=[]
        async def upstream(ws):
            requests.append(json.loads(await ws.recv()))
            await ws.send(json.dumps(dict(id=1,result=None)))
            for i,bid in enumerate(('1.02','1.00','1.02'),1):
                await ws.send(json.dumps(event(bid=bid,u=i)))
            await ws.wait_closed()
        async with websockets.serve(upstream,'127.0.0.1',0) as upstream_server:
            port=upstream_server.sockets[0].getsockname()[1]
            collector=asyncio.create_task(sender.collect_group(['XUSDT'],publisher,1,self.stop,
                sender.ConnectLimiter(),endpoint=f'ws://127.0.0.1:{port}/public/ws'))
            self.tasks.append(collector)
            await until(lambda:self.server.counts['quotes']==2)
            rows=[]
            while not self.market.events.empty():
                self.market.decide(self.market.events.get_nowait(),lambda row:rows.append(row))
            self.assertEqual([row.price for row in rows if row.source=='bid0'],['1.02','1.00'])
            self.assertEqual(requests[0]['params'],['xusdt@depth5@100ms'])
            self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.00)
            collector.cancel()
            await asyncio.gather(collector,return_exceptions=True)
            await until(lambda:self.server.counts['upstream_down']>0)
            self.assertIsNone(self.market.send_quote('XUSDT')['bid0'])

    async def test_authentication_failure_does_not_touch_market_generations(self):
        original=dict(self.market.book.generation)
        reader,writer,key=await self.connect(b'wrong-secret-for-offline-tests!!!!!')
        self.assertEqual(await asyncio.wait_for(reader.read(1),1.),b'')
        writer.close()
        await writer.wait_closed()
        self.assertEqual(self.market.book.generation,original)
        self.assertFalse(self.server.active)

    async def test_late_frame_keeps_authenticated_socket_open_and_reaches_owner(self):
        reader,writer,key=await self.connect()
        self.assertTrue((await wire.read_control(reader))['ok'])
        for row in (dict(t='state',g=1,epoch=1,up=True,seq=1),dict(quote(bid='1.02'),seq=2)):
            writer.write(wire.frame(row,key))
        await writer.drain()
        await until(lambda:self.server.counts['quotes']==1)
        generations=dict(self.market.book.generation)
        for row in (dict(quote(u=2,age_ms=250,bid='0.5'),seq=3),dict(quote(u=3,bid='1.00'),seq=4)):
            writer.write(wire.frame(row,key))
        await writer.drain()
        await until(lambda:self.server.counts['quotes']==2)
        metrics=self.server.metrics()
        self.assertEqual(metrics['active_shards'],[0])
        self.assertTrue(metrics['listening'])
        self.assertEqual(metrics.get('disconnects',0),0)
        self.assertEqual(metrics['stale_received'],1)
        self.assertEqual(self.market.book.generation,generations)
        rows=[]
        while not self.market.events.empty():
            self.market.decide(self.market.events.get_nowait(),lambda row:rows.append(row.price))
        self.assertEqual(rows,['1.02','0.5','1.00'])
        self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.)
        writer.close()
        await writer.wait_closed()
        await until(lambda:not self.server.active)

    async def test_signed_sequence_gap_revokes_queued_quotes_and_tick_remains_usable(self):
        reader,writer,key=await self.connect()
        self.assertTrue((await wire.read_control(reader))['ok'])
        for row in (dict(t='state',g=1,epoch=1,up=True,seq=1),dict(quote(),seq=2)):
            writer.write(wire.frame(row,key))
        await writer.drain()
        await until(lambda:self.server.counts['quotes']==1)
        old=self.market.book.latest_ingress['XUSDT']
        writer.write(wire.frame(dict(t='ping',seq=4),key))
        await writer.drain()
        self.assertEqual(await asyncio.wait_for(reader.read(1),1.),b'')
        writer.close()
        await writer.wait_closed()
        await until(lambda:not self.server.active)
        self.assertGreater(self.market.book.generation[1],old.generation)
        self.market.group_connected(1)
        self.market.update('XUSDT','1.04',int(time.time()*1000))
        while not self.market.events.empty():
            self.market.decide(self.market.events.get_nowait(),lambda row:None)
        self.assertEqual(self.market.send_quote('XUSDT')['selected'],1.04)

    async def test_relay_mode_launches_independent_aggtrade_bookticker_and_listener(self):
        with patch.object(self.market,'_receive_feeds',new_callable=AsyncMock) as receive:
            await self.market._receive()
        feeds=receive.call_args.args[0]
        self.assertEqual([row[1] for row in feeds],['aggTrade','bookTicker'])
        self.assertIs(feeds[1][0],self.market.direct_book)
        self.assertEqual(feeds[1][2],'wss://fstream.binance.com/public/ws')
        self.assertEqual(receive.call_args.kwargs['auxiliary'],(self.market._run_depth_relay_threaded,))

    async def test_sender_overflow_aborts_instead_of_silent_crossing_loss(self):
        publisher=sender.Publisher(self.market.book.groups,1,queue_size=1)
        channel=publisher.channels[0]
        self.tasks.append(asyncio.create_task(channel.run('127.0.0.1',self.server.port,SECRET,self.stop)))
        await until(lambda:channel.queue is not None)
        publisher.group_connected(1)
        publisher.publish(quote())  # Same turn: the one-item queue still contains UP.
        self.assertEqual(channel.counts['overflow'],1)
        self.assertIsNone(channel.queue)
        await until(lambda:not self.server.active)

    async def test_listener_bind_failure_retries_without_stopping_direct_bookticker_or_tick(self):
        other=DualMarket(['XUSDT'],Path(self.temp.name)/'unused2.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=self.server.port,secret=SECRET,shards=1))
        async def launch(feeds,tasks):
            other.group_connected(1)
            other.direct_book.group_connected(1)
            other.update('XUSDT','1.04',int(time.time()*1000))
            other.update_direct_book('XUSDT','1.01','2',int(time.time()*1000),1)
        with patch.object(other,'_launch_receivers',side_effect=launch):
            task=asyncio.create_task(other._receive())
            try:
                await until(lambda:other.depth_relay.counts['listener_failures']>0)
                self.assertFalse(task.done())
                self.assertNotIn(-1,other.errors)
                self.assertFalse(other.depth_relay.metrics()['listening'])
                self.assertEqual(other.send_quote('XUSDT')['bid0'],1.01)
                self.assertEqual(other.send_quote('XUSDT')['tick'],1.04)
            finally:
                other._async_stop.set()
                await task


class HybridBookTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.market=DualMarket(['XUSDT'],Path(self.temp.name)/'unused.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=SECRET,shards=1))
        self.receiver=self.market.depth_relay
        self.states,self.last_u={},{}
        self.apply(dict(t='state',g=1,epoch=1,up=True))
        self.market.direct_book.group_connected(1)

    def apply(self,row):
        self.receiver.apply(row,(1,),self.states,self.last_u,time.monotonic_ns(),time.time_ns()//1000)

    def direct(self,bid='1.02',u=1,age_ms=0):
        self.market.update_direct_book('XUSDT',bid,'2',int(time.time()*1000)-age_ms,u)

    def drain(self):
        rows=[]
        while not self.market.events.empty():
            self.market.decide(self.market.events.get_nowait(),lambda row:rows.append(row))
        return rows

    def test_relay_disconnect_does_not_revoke_direct_book_or_tick(self):
        self.market.group_connected(1)
        self.market.update('XUSDT','1.04',int(time.time()*1000))
        self.apply(quote())
        self.direct()
        direct_generation=dict(self.market.direct_book.generation)
        self.receiver.invalidate((1,),'relay disconnected')
        rows=self.drain()
        self.assertEqual({r.source for r in rows},{'tick','bookTicker'})
        self.assertEqual(self.market.direct_book.generation,direct_generation)
        self.assertEqual(self.market.admission_quote('XUSDT')['bid0'],1.02)
        self.assertEqual(self.market.send_quote('XUSDT')['bid_origin'],'bookTicker')
        self.assertEqual(self.market.prices(),{'XUSDT':1.04})
        self.assertTrue(self.market.healthy())
        metrics=self.market.metrics()
        self.assertEqual(metrics['recent_errors'][0]['source'],'relay')
        self.assertFalse(metrics['bookTicker_errors'])

    def test_direct_failure_does_not_revoke_relay_and_relay_recovers_without_direct(self):
        self.direct()
        self.apply(quote())
        self.market.direct_book.group_failed(1,'local book EOF')
        self.drain()
        self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.01)
        self.assertEqual(self.market.admission_quote('XUSDT')['timing']['quote_origin'],'depth5_relay')
        self.assertTrue(self.market.healthy())
        self.receiver.invalidate((1,),'relay EOF')
        self.assertIsNone(self.market.send_quote('XUSDT')['bid0'])
        self.apply(dict(t='state',g=1,epoch=2,up=True))
        self.apply(quote(epoch=2))
        self.drain()
        self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.01)

    def test_newest_exchange_quote_wins_over_lower_older_quote_arriving_later(self):
        self.direct(bid='1.03',age_ms=5)
        self.apply(quote(bid='1.00',age_ms=50))
        self.drain()
        for result in (self.market.admission_quote('XUSDT'),self.market.send_quote('XUSDT')):
            self.assertEqual(result['bid0'],1.03)
            self.assertEqual(result['bid_origin'],'bookTicker')
        self.assertEqual(self.market.entry_prices(),{'XUSDT':1.03})
        self.assertEqual(self.market.entry_prices(['XUSDT']),{'XUSDT':1.03})
        self.assertEqual(self.market.risk_prices(),{'XUSDT':1.03})
        self.assertNotIn('relay_evidence',self.market.admission_quote('XUSDT'))

    def test_newer_relay_can_replace_direct_without_update_id_collision(self):
        self.direct(bid='1.03',u=999,age_ms=50)
        self.apply(quote(bid='1.01',u=1))
        self.drain()
        self.assertEqual(self.market.send_quote('XUSDT')['bid_origin'],'depth5_relay')
        self.assertEqual(self.market.admission_quote('XUSDT')['bid0'],1.01)

    def test_expired_sources_cannot_be_revived_by_fallback(self):
        self.direct()
        self.apply(quote())
        self.drain()
        clock=self.market._quote_clock()
        later=(clock[0]+.2,clock[1]+.2,clock[2]+200_000_000)
        with patch.object(self.market,'_quote_clock',return_value=later):
            self.assertIsNone(self.market.admission_quote('XUSDT')['selected'])
            self.assertIsNone(self.market.send_quote('XUSDT')['selected'])

    def test_rejected_views_wait_for_new_data_independently_on_each_source(self):
        self.direct()
        self.apply(quote())
        self.drain()
        self.market.reject_entry_quotes('XUSDT',self.market.send_quote('XUSDT')['observed_watermarks'])
        self.assertIsNone(self.market.admission_quote('XUSDT')['selected'])
        self.direct(u=2)  # Same price, fresh source update must wake retry.
        self.drain()
        self.assertEqual(self.market.admission_quote('XUSDT')['bid0'],1.02)
        self.assertNotIn('relay_evidence',self.market.admission_quote('XUSDT'))

    def test_ingress_screening_replays_both_book_sources_when_a_template_changes(self):
        self.drain()
        queue=self.market.events
        queue.enable_ingress_screening()
        queue.set_policy({'XUSDT':dict(limit_price=1.)},set())
        self.direct(bid='1.024')
        self.apply(quote(bid='1.025'))
        self.assertTrue(queue.empty())
        queue.set_policy({'XUSDT':dict(limit_price=1.02)},set())
        self.assertEqual({r.source for r in self.drain()},{'bid0','bookTicker'})
        self.assertEqual(queue.replayed['bookTicker'],1)


class TradeIntegrationTests(unittest.TestCase):
    def harness(self):
        from tests.test_dual_trade import DualTradeTests
        harness=DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        harness.setUp()
        self.addCleanup(harness.doCleanups)
        market=harness.trade.market
        market.update('N0USDT','1.06',int(harness.case.now*1000))  # tick alone cannot admit this pair.
        while not market.events.empty():
            market.decide(market.events.get_nowait(),lambda tick:None)
        return harness

    def forward(self,harness):
        market=harness.trade.market
        receiver=DepthRelayServer(market,host='127.0.0.1',port=0,secret=SECRET,shards=1)
        group=market.book.group_for['N0USDT']
        states,last_u={},{}
        with patch('time.time_ns',return_value=int(harness.case.now*1e9)):
            receiver.apply(dict(t='state',g=group,epoch=1,up=True),(group,),states,last_u,
                           time.monotonic_ns(),time.time_ns()//1000)
            row=quote('N0USDT',bid='1.001',group=group)
            receiver.apply(row,(group,),states,last_u,time.monotonic_ns(),time.time_ns()//1000)
            while not market.events.empty():
                market.decide(market.events.get_nowait(),harness.trade.on_tick)
        return receiver

    def test_forwarded_depth_can_register_and_send_the_existing_dual_pair(self):
        harness=self.harness()
        receiver=self.forward(harness)
        self.assertEqual(len(harness.batches),1)
        self.assertEqual(len(harness.batches[0]),2)
        self.assertEqual({r['strategy_leg'] for r in harness.trade.tracked.values()},{'NEW','BASE'})
        self.assertTrue(all(r['entry_qualified_by']=='depth' for r in harness.trade.tracked.values()))
        cid,row=next(iter(harness.trade.tracked.items()))
        receiver.invalidate((harness.trade.market.book.group_for['N0USDT'],),'offline test disconnect')
        from v9711_live.execution.submit_errors import EntryQuoteUnavailable
        with self.assertRaises(EntryQuoteUnavailable):
            harness.trade._entry_quote_send_snapshot('N0USDT',cid,row['limit_price'])

    def test_durable_delay_expiring_near_relay_admission_sends_neither_pair_member(self):
        harness=self.harness()
        original=harness.trade.client.place_dual_limit_pair
        clock=time.monotonic_ns
        def delayed(requests):
            with patch.object(time,'monotonic_ns',side_effect=lambda:clock()+200_000_000):
                return original(requests)
        harness.trade.client.place_dual_limit_pair=delayed
        self.forward(harness)
        self.assertFalse(harness.batches)
        self.assertTrue(harness.trade.ledger.state['dual_entry_outcomes'])

    def test_relay_disconnect_can_use_fresh_direct_book_at_send_under_the_original_pair_ceiling(self):
        harness=self.harness()
        old=harness.trade.market
        market=DualMarket(old.symbols,old.output,book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=SECRET,shards=1))
        harness.trade.market=market
        market.group_connected(1)
        market.update('N0USDT','1.06',int(harness.case.now*1000))
        receiver=self.forward(harness)
        self.assertEqual(len(harness.batches),1)
        cid,row=next(iter(harness.trade.tracked.items()))
        receiver.invalidate((market.book.group_for['N0USDT'],),'test relay EOF')
        group=market.direct_book.group_for['N0USDT']
        market.direct_book.group_connected(group)
        market.update_direct_book('N0USDT','1.001','2',int(harness.case.now*1000),1)
        result=harness.trade._entry_quote_send_snapshot('N0USDT',cid,row['limit_price'])
        self.assertEqual(result['entry_send_check'],'source_failover_passed')
        self.assertEqual(result['entry_bid_origin'],'bookTicker')
        self.assertEqual(result['entry_qualified_by'],'depth')
        market.update_direct_book('N0USDT','1.06','2',int(harness.case.now*1000),2)
        from v9711_live.execution.submit_errors import EntryQuoteUnavailable
        with self.assertRaises(EntryQuoteUnavailable):
            harness.trade._entry_quote_send_snapshot('N0USDT',cid,row['limit_price'])


if __name__=='__main__':
    unittest.main()
