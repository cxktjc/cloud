"""Offline aggTrade burst and partial STBL replay with real owner admission."""
import json
import unittest
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from tests import test_dual_rotation as rotation
from v9711_live.execution.rapid_drop import DropWindow
from types import SimpleNamespace


class BurstTests(unittest.TestCase):
    def setUp(self):
        self.r = rotation.DualRotationTests('test_base_and_new_share_230_vacancy_distance')
        self.r.setUp()
        self.addCleanup(self.r.doCleanups)
        self.h, self.t = self.r.h, self.r.trade
        self.m = self.t.market
        self.t._load_dual_signal(self.h.case.now)
        self.m.events.enable_ingress_screening()
        self.now = round(self.h.case.now*1000)+100

    def send(self, price, age, lag, sell=True, qty='1', drain=True):
        self.h.case.now = (self.now-age+lag)/1000
        self.m.update('N8USDT', str(price), self.now-age, event_time_ms=self.now-age,
                      buyer_maker=sell, trade_qty=qty)
        if drain:
            while not self.m.events.empty():
                tick = self.m.events.get_nowait()
                if tick:
                    self.m.decide(tick, self.t.on_tick)
                self.m.events.task_done()

    def test_exact_threshold_and_direction(self):
        p = SimpleNamespace(token=1,rapid=1.027)
        for lag,prior,sell,qty,t,ok in ((20,3,True,'1',80,False),
                (21,3,True,'1',80,True),(21,25,True,'1',80,False),
                (21,3,False,'1',80,False),(21,3,True,'10',80,False),
                (21,3,True,'1',110,False)):
            w = DropWindow(p,1,1,0,1.029,prior)
            w.push(p,1.029,0,prior,qty,False)
            w.push(p,1.028,30,prior,'2',sell)
            self.assertEqual(bool(w.push(p,1.027,t,lag,'2',True)),ok)

    def test_rapid_boundary_uses_same_limit_and_pair(self):
        self.send(1.029,90,3,False)
        self.send(1.028,60,4,qty='2')
        self.send(1.027,10,25,qty='3')
        self.assertEqual(len(self.h.batches),1)
        self.assertEqual({float(w['price']) for w in self.h.batches[0]}, {1.,.995})
        self.assertTrue(all(r['rapid_drop']['prints']==3 for r in self.t.tracked.values()))

    def test_sparse_prints_at_window_boundary(self):
        p = SimpleNamespace(token=1,rapid=1.027)
        for span in (94,100,101):
            w = DropWindow(p,1,1,0,1.03,3)
            w.push(p,1.03,0,3,'1',True)
            w.push(p,1.04,94,3,'2',False)
            hit = w.push(p,1.026,94+span,25,'4',True)
            self.assertEqual(bool(hit),span <= 100)
            if hit:
                self.assertEqual(hit[4:], (2,1,4.,6.))

    def test_above_rapid_range_and_quiet_near_price_do_not_send(self):
        self.send(1.05,90,3)
        self.send(1.0271,10,25)
        self.send(1.025,0,4)
        self.assertFalse(self.h.batches)

    def test_full_queue_retains_rapid_proof(self):
        self.send(1.05,90,3)
        self.m.events.maxsize = 1
        self.m.events.notify_owner()
        self.send(1.026,10,25,drain=False)
        self.assertTrue(self.m.entry_opportunities.contains('N8USDT'))
        self.t._service_entry_opportunities(limit=8,budget_seconds=.1)
        self.assertEqual(len(self.h.batches),1)

    def test_disconnect_resets_window(self):
        self.send(1.05,90,3)
        self.m.group_failed(1, 'scheduled reconnect')
        self.m.group_connected(1)
        self.send(1.026,10,25)
        self.assertFalse(self.h.batches)

    def test_rapid_single_sweep_does_not_require_three_prints(self):
        self.send(1.05,90,3)
        self.send(1.026,10,25)
        self.assertEqual(len(self.h.batches),1)

    def test_stale_proof_cannot_widen_vacancy(self):
        self.send(1.05,90,3)
        self.send(1.026,10,25,drain=False)
        self.h.case.now += .4
        self.t._service_entry_opportunities(limit=8,budget_seconds=.1)
        self.assertFalse(self.h.batches)

    def test_rapid_rotation_still_requires_improvement(self):
        self.r.build()
        self.send(1.05,90,3)
        self.send(1.026,10,25)
        self.assertEqual(len(self.h.batches),8)
        self.r.quote('N0USDT',1.04)
        self.send(1.025,0,26)
        self.assertEqual(len(self.h.batches),9)
        self.assertEqual(len(self.t.dual_book.pending_groups()),8)

    def test_stbl_normal_route_with_eight_rotatable_groups(self):
        # N8 is the fixture alias for STBL. Assume a replaceable group at 1.8%.
        for plan in self.h.payload['candidate_templates']:
            if plan['symbol'] == 'N8USDT':
                plan['limit_price'] = .01722825 if plan['strategy_leg']=='NEW' else .01714
        atomic_write_json(cfg.DESIRED_FILE,self.h.payload)
        metadata = json.loads(cfg.EXCHANGE_INFO_CACHE_FILE.read_text(encoding='utf-8'))
        metadata['symbols']['N8USDT']['tick'] = '.00001'
        self.t.client.publish_metadata_snapshot(metadata,'stbl-price-precision')
        self.r.build()
        self.send(.01766,2,3,None,None)
        self.send(.01765,1,3,None,None)
        self.assertEqual(len(self.h.batches),8)
        self.h.case.now = (self.now+4)/1000
        self.m.update_book('N8USDT','0.01747','1',self.now-1,1)
        while not self.m.events.empty():
            tick = self.m.events.get_nowait()
            if tick:
                self.m.decide(tick,self.t.on_tick)
            self.m.events.task_done()
        self.assertEqual(len(self.h.batches),9)
        self.assertIn(.01722,[float(w['price']) for w in self.h.batches[-1]])
        self.send(.01722,0,21,None,None)
        self.assertEqual(len(self.h.batches),9)
        self.assertTrue(all(w['symbol']=='N8USDT' for w in self.h.batches[-1]))
        self.assertEqual(len(self.t.dual_book.pending_groups()),8)
