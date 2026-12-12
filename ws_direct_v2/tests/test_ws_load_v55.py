"""Offline socket handoff, burst accounting and admission time boundaries."""
import asyncio
import json
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from collectors import ticker_ws, ws_subscriptions
from tests.test_dynamic_subscriptions import Socket, eventually
from v9711_live.execution.ws_market import DualMarket
from v9711_live.execution.ws_load import SocketLoad
from v9711_live.execution.terminal import market_load_lines


def fixture():
    market = DualMarket(['AUSDT','BUSDT','CUSDT','DUSDT'], Path('unused'),
                        group_size=2, book_group_size=2, book_source='direct')
    market.set_signal_subscriptions(market.symbols)
    return market


class LoadTests(unittest.TestCase):
    def setUp(self):
        self.m = fixture()
        self.load = self.m._socket_load = SocketLoad(self.m)
        self.load.controls = {i: ws_subscriptions.DynamicSubscriptions() for i in (1,2)}
        self.load.refresh()

    def hot(self, n=3):
        for _ in range(n):
            self.load.counts = dict(AUSDT=4200, BUSDT=6000, CUSDT=200, DUSDT=200)
            self.load.poll(self.load.last+10.1)

    def test_wait_then_timeout_keeps_old_route(self):
        self.hot(2)
        self.assertIsNone(self.load.pending)
        self.hot(1)
        s, target, end = self.load.pending
        self.assertIn(s, self.load.controls[target].desired)
        self.assertIn(s, self.load.controls[1].desired)
        self.load.poll(end+.01)
        self.assertEqual(self.load.timeouts, 1)
        self.assertNotIn(s, self.load.controls[target].desired)
        self.assertEqual(self.m.group_for[s], 1)

    def test_qv_removal_fences_both_routes(self):
        self.hot()
        s = self.load.pending[0]
        self.m.set_signal_subscriptions(set(self.m.symbols)-{s})
        self.load.refresh()
        self.assertFalse(self.load.pending)
        self.assertTrue(all(s not in c.desired for c in self.load.controls.values()))

    def test_avoid_moving_single_dominant_symbol_or_failed_target(self):
        for _ in range(3):
            self.load.counts = dict(AUSDT=10000)
            self.load.poll(self.load.last+10.1)
        self.assertFalse(self.load.pending)
        self.m.errors[2] = 'offline'
        self.hot()
        self.assertFalse(self.load.pending)

    def test_cold_start_stripes_only_eligible(self):
        m = fixture()
        m.set_signal_subscriptions(['AUSDT', 'BUSDT'])
        l = SocketLoad(m)
        l.startup()
        self.assertNotEqual(m.group_for['AUSDT'], m.group_for['BUSDT'])
        before = dict(m.group_for)
        m.set_signal_subscriptions(['AUSDT', 'CUSDT'])
        l.startup()
        self.assertEqual(m.group_for, before)

    def test_bounded_diagnostics_and_display(self):
        for i in range(500):
            now = (i+1)*200_000_000
            self.load.trace('AUSDT',1,1001,1000,1050,now,now+100000,now+200000)
        self.assertEqual(len(self.load.samples),256)
        self.assertEqual(len(self.load.slow),16)
        data = self.load.snapshot()
        self.assertEqual(data['sample_ms']['E_recv']['maximum'],49)
        self.assertIn('AUSDT',' '.join(market_load_lines({'ws_load':{'tick':data}})))


class SocketTests(unittest.IsolatedAsyncioTestCase):
    async def run_move(self, stream):
        m = fixture()
        f = m if stream == 'aggTrade' else m.book
        load = f._socket_load = SocketLoad(f)
        sockets = {i:Socket() for i in (1,2)}
        load.controls = {i:ws_subscriptions.DynamicSubscriptions() for i in sockets}
        load.refresh()
        stop = asyncio.Event()
        pending = iter(sockets.values())
        class Connection:
            async def __aenter__(self):
                return next(pending)
            async def __aexit__(self,*args):
                pass
        async def send(i, seq, price='1'):
            stamp = int(time.time()*1000)
            await sockets[i].frames.put(json.dumps(dict(e=stream,s='AUSDT',T=stamp,E=stamp,
                p=price,b=price,B='2',q='2',u=seq,a=seq if stream=='aggTrade' else '2',A='2')))
        with patch.object(ticker_ws.websockets,'connect',return_value=Connection()), patch.object(
                ws_subscriptions,'CONTROL_INTERVAL',0.):
            tasks = [asyncio.create_task(ticker_ws.consume_group(f.groups[i-1],f,
                    base=ticker_ws.MARKET_SUBSCRIBE_WS_BASE,stream_kind=stream,
                    ping_interval=30,ping_timeout=20,read_timeout=None,reconnect_before=None,
                    stop=stop,group_index=i,subscribe=True,subscriptions=load.controls[i])) for i in sockets]
            try:
                await eventually(lambda: all(s.requests for s in sockets.values()))
                await send(1,1)
                await send(2,2)
                await eventually(lambda: load.sequence.get('AUSDT') == 1)
                load.pending = ('AUSDT',2,time.monotonic()+10)
                load.refresh()
                await eventually(lambda: len(sockets[2].requests)==2)
                await send(2,1)
                await send(1,2,'1.1')
                await eventually(lambda: load.sequence.get('AUSDT') == 2)
                self.assertEqual(f.group_for['AUSDT'],1)
                await send(2,3,'1.1')
                await eventually(lambda: load.moves==1)
                self.assertEqual(f.latest_ingress['AUSDT'].group,2)
                self.assertEqual(f.group_for['AUSDT'],2)
                await eventually(lambda: len(sockets[1].requests)==2)
                self.assertEqual(sockets[1].requests[-1]['method'],'UNSUBSCRIBE')
                await send(1,4,'0.5')
                for seq in range(4,145):
                    await send(2,seq,str(seq))
                await eventually(lambda: load.sequence.get('AUSDT') == 144)
                seen = []
                while not m.events.empty():
                    tick = m.events.get_nowait()
                    if tick:
                        m.decide(tick,lambda t:seen.append(t.price))
                    m.events.task_done()
                self.assertNotIn('0.5',seen)
                self.assertEqual(len(seen),144)
                self.assertEqual(len(load.snapshot()['sample_ms']),5)
                f.group_failed(1,'scheduled reconnect')
                self.assertEqual(f.latest_ingress['AUSDT'].generation, f.generation[2])
            finally:
                stop.set()
                for t in tasks:
                    t.cancel()
                await asyncio.gather(*tasks,return_exceptions=True)

    async def test_tick(self):
        await self.run_move('aggTrade')

    async def test_book(self):
        await self.run_move('bookTicker')
