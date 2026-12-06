"""Joint views preserve ordered valuation, live exits, time gates and exact ownership."""
from pathlib import Path
from copy import deepcopy
from dataclasses import replace
import tempfile
import time
from unittest.mock import patch, Mock
import unittest

from tests import test_dual_trade as fixtures
from tests import test_dual_capacity_follow as follows
from v9711_live.execution.ws_market import DualMarket


class JointPriceViewTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.market=DualMarket(['N0USDT','N1USDT'],Path(self.temp.name)/'unused.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=b'offline-joint-view-secret-32-bytes!!',shards=1))
        self.stamp=int(time.time()*1000)
        for feed in self.market.quote_feeds:
            feed.group_connected(1)
        for symbol in self.market.symbols:
            self.market.update(symbol,'3',self.stamp)
            self.market.update_book(symbol,'1','2',self.stamp-20,1,relay_timing=(self.stamp,)*3+(20000,))
            self.market.update_direct_book(symbol,'2','2',self.stamp-10,1)
        self.drain()

    def drain(self):
        while not self.market.events.empty():
            self.market.decide(self.market.events.get_nowait(),lambda row:None)

    def compare(self):
        clock=self.market._quote_clock()
        with patch.object(self.market,'_quote_clock',return_value=clock):
            expected=(self.market.risk_prices(self.market.symbols),
                {s:q['selected'] for s in self.market.symbols
                 if (q:=self.market.send_quote(s))['selected'] is not None})
            view=self.market.position_price_views(self.market.symbols)
            self.assertEqual((view.owner,view.live),expected)
        return expected

    def test_joint_view_preserves_newest_book_and_unprocessed_rebound(self):
        self.assertEqual(self.compare(),({'N0USDT':2.,'N1USDT':2.},)*2)
        self.market.update_direct_book('N0USDT','2.5','2',self.stamp,2)
        owner,live=self.compare()
        self.assertEqual(owner['N0USDT'],2.)
        self.assertEqual(live['N0USDT'],2.5)
        self.market.book.group_failed(1,'relay EOF')
        self.compare()
        self.market.direct_book.group_failed(1,'book EOF')
        self.compare()

    def test_freshness_and_zero_quantity_change_live_views_without_reusing_old_result(self):
        self.market.reject_entry_quotes('N0USDT')  # Risk/exit views never use entry retry cutoffs.
        self.compare()
        clock=self.market._quote_clock()
        later=clock[0]+.2,clock[1]+.2,clock[2]+200_000_000
        with patch.object(self.market,'_quote_clock',return_value=later):
            view=self.market.position_price_views(self.market.symbols)
            owner,live=view.owner,view.live
            self.assertEqual(owner,{'N0USDT':2.,'N1USDT':2.})
            self.assertFalse(live)
        self.market.update_direct_book('N0USDT','2','0',self.stamp,2)
        self.compare()
        self.market.book.group_connected(1)
        self.market.update_book('N0USDT','1.5','2',self.stamp+1,2,
                                relay_timing=(self.stamp,)*3+(20000,))
        self.compare()

    def test_entry_source_age_does_not_hide_a_recently_received_position_exit_price(self):
        for feed in self.market.quote_feeds:
            with feed._lock:
                for cache in (feed.latest_ingress, feed.processed):
                    tick = cache.get('N0USDT')
                    if tick is not None:
                        cache['N0USDT'] = replace(tick,
                            relay_timing=(self.stamp/1000, self.stamp/1000, self.stamp/1000, 200000),
                            source_age_ms=200.)

        view = self.market.position_price_views(['N0USDT'])
        self.assertEqual(view.live['N0USDT'], 2.)
        quote = self.market.send_quote('N0USDT')
        self.assertIsNone(quote['selected'])

    def test_one_lock_per_source_and_send_guard_independently_observes_a_later_disconnect(self):
        enters={feed.source:0 for feed in self.market.quote_feeds}
        class Lock:
            def __init__(self,feed):
                self.lock,self.source=feed._lock,feed.source
            def __enter__(self):
                enters[self.source]+=1
                return self.lock.__enter__()
            def __exit__(self,*args):
                return self.lock.__exit__(*args)
        for feed in self.market.quote_feeds:
            feed._lock=Lock(feed)
        view=self.market.position_price_views(self.market.symbols)
        owner,live=view.owner,view.live
        self.assertEqual(set(enters.values()),{1})
        self.market.direct_book.group_failed(1,'after view capture')
        self.market.book.group_failed(1,'after view capture')
        self.assertEqual(live['N0USDT'],2.)
        self.assertEqual(self.market.send_quote('N0USDT')['selected'],3.)

    def test_local_view_is_invalidated_by_expiry_disconnect_rebound_and_unknown_coin_is_unpriced(self):
        clock=self.market._quote_clock()
        with patch.object(self.market,'_quote_clock',return_value=clock):
            view=self.market.position_price_views(self.market.symbols)
            self.assertTrue(view.current(self.market))
            unknown=self.market.position_price_views(['OUTSIDEUSDT'])
            self.assertEqual((unknown.owner,unknown.live),({},{}))
        later=clock[0]+.2,clock[1]+.2,clock[2]+200_000_000
        with patch.object(self.market,'_quote_clock',return_value=later):
            self.assertFalse(view.current(self.market))
        self.market.update_direct_book('N0USDT','2.5','2',self.stamp,2)
        self.assertFalse(view.current(self.market))
        fresh=self.market.position_price_views(self.market.symbols)
        self.market.book.group_failed(1,'after capture')
        self.assertFalse(fresh.current(self.market))

    def test_joint_view_obeys_a_stricter_configured_relay_age(self):
        self.market.book.relay_max_age_seconds=.08
        self.market.update_book('N0USDT','1.5','2',self.stamp+10,2,
                                relay_timing=(self.stamp,)*3+(20000,))
        clock=self.market._quote_clock()
        with patch.object(self.market,'_quote_clock',return_value=clock):
            view=self.market.position_price_views(self.market.symbols)
            self.assertTrue(view.current(self.market))
        later=clock[0]+.07,clock[1]+.07,clock[2]+70_000_000
        with patch.object(self.market,'_quote_clock',return_value=later):
            self.assertFalse(view.current(self.market))
            self.assertEqual(self.market.send_quote('N0USDT')['selected'],2.)

    def test_expiry_of_an_older_unselected_book_does_not_change_the_joint_price(self):
        self.market.book.relay_max_age_seconds=.08
        clock=self.market._quote_clock()
        with patch.object(self.market,'_quote_clock',return_value=clock):
            view=self.market.position_price_views(self.market.symbols)
        later=clock[0]+.07,clock[1]+.07,clock[2]+70_000_000
        with patch.object(self.market,'_quote_clock',return_value=later):
            self.assertTrue(view.current(self.market))
            self.assertEqual(view.live['N0USDT'],self.market.send_quote('N0USDT')['selected'])


class JointOwnerTests(unittest.TestCase):
    def setUp(self):
        self.h=fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade=self.h.trade

    def test_incumbent_fast_identity_is_revoked_when_row_or_templates_are_replaced(self):
        self.h.event()
        with patch.object(self.trade,'_rotation_plans',wraps=self.trade._rotation_plans) as plans:
            self.trade._admit_symbol('N0USDT',None,self.h.case.now)
            self.assertEqual(plans.call_count,1)
            self.trade._admit_symbol('N0USDT',None,self.h.case.now)
            self.assertEqual(plans.call_count,1)
            self.trade._dual_templates['N0USDT']=dict(self.trade._dual_templates['N0USDT'])
            self.trade._admit_symbol('N0USDT',None,self.h.case.now)
            self.assertEqual(plans.call_count,2)
            self.trade.tracked.clear()
            self.trade._admit_symbol('N0USDT',None,self.h.case.now)
            self.assertEqual(plans.call_count,3)

    def test_joint_position_read_is_once_per_owner_event_and_fill_during_capacity_gets_fresh_exit_prices(self):
        self.h.event()
        self.h.fill('NEW')
        with patch.object(self.trade.market,'position_price_views',wraps=self.trade.market.position_price_views) as view:
            self.h.event(price=1.002)
            self.assertEqual(view.call_count,1)
        original=self.trade._enforce_position_cap
        def reveal_fill(**kwargs):
            original(**kwargs)
            self.trade.positions['new-coin']=dict(symbol='N1USDT',strategy_leg='NEW',quantity=1,
                entry_price=1.,entry_bar_open_ms=self.h.case.bar,exit_due_epoch=self.h.case.now+100)
        with patch.object(self.trade,'_enforce_position_cap',side_effect=reveal_fill), \
             patch.object(self.trade,'_risk_prices',return_value={'N0USDT':1.002,'N1USDT':.99}) as fresh, \
             patch.object(self.trade,'_check_exits') as exits:
            self.h.event(price=1.003)
            fresh.assert_called_once()
            self.assertEqual(exits.call_args.args[0]['N1USDT'],.99)

    def test_quote_change_during_capacity_refreshes_exit_prices(self):
        self.h.event()
        self.h.fill('NEW')
        original=self.trade._enforce_position_cap
        updated=[False]
        def update_price(**kwargs):
            original(**kwargs)
            if not updated[0]:
                updated[0]=True
                self.trade.market.update('N0USDT','.70',int(self.h.case.now*1000))
        with patch.object(self.trade,'_enforce_position_cap',side_effect=update_price), \
             patch.object(self.trade,'_risk_prices',wraps=self.trade._risk_prices) as fresh, \
             patch.object(self.trade,'_check_exits') as exits:
            self.h.event(price=1.002)
            self.assertGreaterEqual(fresh.call_count,1)
            self.assertTrue(all(call.args[0]['N0USDT']==.7 for call in exits.call_args_list))

    def test_unexpected_large_position_set_keeps_the_existing_risk_path(self):
        self.h.event()
        self.h.fill('NEW')
        position=next(iter(self.trade.positions.values()))
        for i in range(16):
            self.trade.positions[f'extra-{i}']=dict(position,symbol=f'EXTRA{i}USDT')
        with patch.object(self.trade.market,'position_price_views') as joint, \
             patch.object(self.trade,'_enforce_position_cap') as cap, \
             patch.object(self.trade,'_risk_prices',return_value={'N0USDT':1.002}) as fresh, \
             patch.object(self.trade,'_check_exits') as exits:
            self.h.event(price=1.002)
            joint.assert_not_called()
            cap.assert_called_once_with()
            fresh.assert_called_once()
            self.assertEqual(exits.call_args.args[0],{'N0USDT':1.002})


class FollowPublicationTests(unittest.TestCase):
    def setUp(self):
        self.h=follows.DualCapacityFollowTests('test_follow_quantity_is_fixed_and_withdrawal_cancels_original_identity')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade=self.h.trade

    def test_unchanged_publication_reuses_targets_but_confirmation_and_expiry_are_rechecked(self):
        target=self.h.target(bar=self.h.h.case.bar)
        self.h.publish([target])
        now=target['entry_bar_open_ms']/1000+179
        payload=deepcopy(self.h.h.payload)
        payload.update(generated_at_epoch=now,expires_at_epoch=now+30)
        reader=Mock(revision=10,last_read_status='valid')
        reader.read.return_value=payload
        self.trade._desired_reader=reader
        with patch.object(self.trade,'_refresh_dual_follow_targets',wraps=self.trade._refresh_dual_follow_targets) as refresh:
            self.trade._load_dual_signal(now)
            self.trade._load_dual_signal(now+.001)
            self.assertEqual(refresh.call_count,1)
            self.assertFalse(self.trade._dual_follow_targets)
            # The exact same immutable publication crosses a time boundary.
            target_due=target['entry_bar_open_ms']/1000+180
            self.trade._load_dual_signal(target_due)
            self.assertEqual(len(self.trade._dual_follow_targets),1)
            self.trade._load_dual_signal(target_due+.001)
            self.assertEqual(refresh.call_count,2)
            # A later publication remains valid through the leg's expiry.
            later=deepcopy(payload)
            later.update(generated_at_epoch=target['exit_due_epoch']-1,
                         expires_at_epoch=target['exit_due_epoch']+10)
            reader.revision=11
            reader.read.return_value=later
            self.trade._load_dual_signal(target['exit_due_epoch']-1)
            self.assertEqual(len(self.trade._dual_follow_targets),1)
            count=refresh.call_count
            self.trade._load_dual_signal(target['exit_due_epoch'])
            self.assertGreater(refresh.call_count,count)
            self.assertFalse(self.trade._dual_follow_targets)
