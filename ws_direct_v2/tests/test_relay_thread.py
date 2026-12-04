"""TCP ingress has its own loop, with one existing ordered strategy owner."""
import asyncio
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from collectors import depth_wire as wire
from tests.test_depth_relay import SECRET, quote, until
from v9711_live.execution.ws_market import DualMarket


class RelayThreadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.market=DualMarket(['XUSDT'],Path(self.temp.name)/'unused.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=SECRET,shards=1))
        self.stop=asyncio.Event()
        self.task=None

    async def asyncTearDown(self):
        self.stop.set()
        if self.task is not None:
            await asyncio.wait_for(self.task,3.)
        self.assertTrue(all(not t.is_alive() for t in self.market._threads))

    async def start(self):
        self.task=asyncio.create_task(self.market._run_depth_relay_threaded(self.stop))
        await until(lambda:self.market.depth_relay.server is not None and
                    self.market.depth_relay.server.is_serving())

    async def test_authenticated_crossing_and_rebound_keep_order_and_stop_closes_listener(self):
        await self.start()
        server=self.market.depth_relay
        self.assertNotEqual(server.receiver_thread_id,threading.get_ident())
        self.assertEqual(server.metrics()['receiver_thread'],'direct-relay-tcp')
        reader,writer=await asyncio.open_connection('127.0.0.1',server.port)
        try:
            challenge=await wire.read_control(reader)
            hello=dict(v=wire.VERSION,session='a'*32,shard=0,shards=1,groups=server.group_hash)
            proof,key=wire.keys(SECRET,challenge['nonce'],hello)
            writer.write(wire.encode(dict(hello=hello,proof=proof))+b'\n')
            await writer.drain()
            self.assertTrue((await wire.read_control(reader))['ok'])
            rows=[dict(t='state',g=1,epoch=1,up=True)]
            rows.extend(quote(bid=p,u=i) for i,p in enumerate(('1.02','.99','1.025'),1))
            for seq,row in enumerate(rows,1):
                writer.write(wire.frame(dict(row,seq=seq),key))
            await writer.drain()
            await until(lambda:server.counts['quotes']==3)
            seen=[]
            while not self.market.events.empty():
                event=self.market.events.get_nowait()
                if event is not None:
                    self.market.decide(event,lambda tick:seen.append(float(tick.price)))
                self.market.events.task_done()
            self.assertEqual(seen,[1.02,.99,1.025])
            self.assertEqual(server.counts['stale_rejected'],0)
        finally:
            writer.close()
            await writer.wait_closed()
        self.stop.set()
        await asyncio.wait_for(self.task,3.)
        self.assertFalse(server.server.is_serving())
        self.assertFalse(server.clients)

    async def test_listener_bind_failure_recovers_on_its_thread_without_harming_other_feeds(self):
        occupied=await asyncio.start_server(lambda r,w:w.close(),'127.0.0.1',0)
        port=occupied.sockets[0].getsockname()[1]
        self.market.depth_relay.port=port
        self.task=asyncio.create_task(self.market._run_depth_relay_threaded(self.stop))
        try:
            await until(lambda:self.market.depth_relay.counts['listener_failures']>0)
            self.assertNotIn(-1,self.market.errors)
            self.assertFalse(self.task.done())
        finally:
            occupied.close()
            await occupied.wait_closed()
        await until(lambda:self.market.depth_relay.server is not None and
                    self.market.depth_relay.server.is_serving())
        self.assertEqual(self.market.depth_relay.port,port)

    async def test_cancel_during_thread_startup_stops_the_independent_loop(self):
        entered=threading.Event()
        async def serve(stop):
            entered.set()
            await stop.wait()
        with patch.object(self.market,'_run_depth_relay',side_effect=serve):
            self.task=asyncio.create_task(self.market._run_depth_relay_threaded(self.stop))
            await until(entered.is_set)
            self.task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await self.task
            self.task=None
        self.assertTrue(all(not t.is_alive() for t in self.market._threads))

    async def test_market_start_and_close_join_both_receiver_loops(self):
        async def launch(feeds,tasks):
            pass  # No external sockets in a lifecycle test.
        with patch.object(self.market,'_launch_receivers',side_effect=launch):
            self.market.start()
            try:
                await until(lambda:self.market.depth_relay.server is not None and
                            self.market.depth_relay.server.is_serving())
                names={t.name for t in self.market._threads if t.is_alive()}
                self.assertEqual(names,{'direct-market-ws','direct-relay-tcp','direct-price-mirror'})
            finally:
                await asyncio.to_thread(self.market.close)
        self.assertNotEqual(self.market.depth_relay.receiver_thread_id,threading.get_ident())
        self.assertFalse(self.market.depth_relay.server.is_serving())
