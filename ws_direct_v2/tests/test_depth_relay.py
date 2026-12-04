"""Real loopback TCP/WS; no broker, account, strategy or production state writes."""
import asyncio
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch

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
    def test_depth5_selects_best_positive_levels_and_preserves_decimal_text(self):
        data = event()
        data['b'] = [['1.000000','4'],['1.020000','0'],['1.010000','7']]
        data['a'] = [['1.050000','3'],['1.030000','8']]
        row = wire.depth5_quote(data,{'XUSDT'},1,1,time.time_ns()//1000)
        self.assertEqual((row['b'],row['B'],row['a'],row['A']),('1.010000','7','1.030000','8'))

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

    def test_source_age_is_not_reset_on_receive_or_send_and_local_latency_is_honest(self):
        before=time.monotonic_ns()
        self.apply(quote(age_ms=110))
        self.drain()
        row=self.market.book.latest_ingress['XUSDT']
        self.assertGreaterEqual(row.received_ns,before)
        self.assertGreater(row.relay_timing[3],100000)
        clock=self.market._quote_clock()
        later=(clock[0]+.06,clock[1]+.06,clock[2]+60_000_000)
        with patch.object(self.market,'_quote_clock',return_value=later):
            self.assertIsNone(self.market.send_quote('XUSDT')['bid0'])
            self.assertIsNone(self.market.admission_quote('XUSDT')['selected'])

    def test_crossings_and_invalidation_are_ordered_without_latest_only_collapse(self):
        for i,bid in enumerate(('1.02','1.00','1.02'),1):
            self.apply(quote(bid=bid,u=i))
        rows=[row for row in self.drain() if row.source=='bid0']
        self.assertEqual([row.price for row in rows],['1.02','1.0','1.02'])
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

    def test_stale_future_wrong_group_and_bad_numeric_quotes_fail_closed(self):
        bad=[quote(age_ms=250),dict(quote(),r=time.time_ns()//1000+1000000),
             dict(quote(),s='YUSDT'),dict(quote(),b='nan'),dict(quote(),epoch=2)]
        for row in bad:
            with self.subTest(row=row),self.assertRaises((ValueError,TimeoutError)):
                self.apply(row)
        self.assertNotIn('XUSDT',self.market.book.latest_ingress)

    def test_public_listener_or_missing_secret_is_refused(self):
        with self.assertRaises(ValueError):
            DepthRelayServer(self.market,host='0.0.0.0',secret=SECRET)
        with self.assertRaises(ValueError):
            DepthRelayServer(self.market,host='127.0.0.1',secret=b'weak')


async def until(predicate,timeout=3.):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(.001)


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

    async def connect(self,secret=SECRET):
        reader,writer=await asyncio.open_connection('127.0.0.1',self.server.port,limit=wire.LIMIT)
        challenge=await wire.read_control(reader)
        hello=dict(v=1,session='a'*32,shard=0,shards=1,groups=self.server.group_hash)
        proof,key=wire.keys(secret,challenge['nonce'],hello)
        writer.write(wire.encode(dict(hello=hello,proof=proof))+b'\n')
        await writer.drain()
        return reader,writer,key

    async def test_actual_binance_ws_parser_to_tcp_to_owner_pipeline(self):
        publisher=sender.Publisher(self.market.book.groups,1)
        channel=publisher.channels[0]
        self.tasks.append(asyncio.create_task(channel.run('127.0.0.1',self.server.port,SECRET,self.stop)))
        await until(lambda:channel.queue is not None)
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
            await until(lambda:self.server.counts['quotes']==3)
            rows=[]
            while not self.market.events.empty():
                self.market.decide(self.market.events.get_nowait(),lambda row:rows.append(row))
            self.assertEqual([row.price for row in rows if row.source=='bid0'],['1.02','1.0','1.02'])
            self.assertEqual(requests[0]['params'],['xusdt@depth5@100ms'])
            self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.02)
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

    async def test_relay_mode_launches_aggtrade_and_listener_without_local_bookticker(self):
        with patch.object(self.market,'_receive_feeds',new_callable=AsyncMock) as receive:
            await self.market._receive()
        feeds=receive.call_args.args[0]
        self.assertEqual([row[1] for row in feeds],['aggTrade'])
        self.assertEqual(receive.call_args.kwargs['auxiliary'],(self.server.run,))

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

    async def test_listener_bind_failure_propagates_after_upstream_startup_finishes(self):
        other=DualMarket(['XUSDT'],Path(self.temp.name)/'unused2.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=self.server.port,secret=SECRET,shards=1))
        with patch.object(other,'_launch_receivers',new_callable=AsyncMock):
            with self.assertRaises(OSError):
                await asyncio.wait_for(other._receive(),1.)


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


if __name__=='__main__':
    unittest.main()
