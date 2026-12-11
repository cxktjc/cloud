"""Display optimization preserves source fencing and does no duplicate serialization."""
import json
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
import tempfile
import threading
import time
from unittest.mock import Mock, patch
import unittest

from v9711_live.execution.ws_market import DualMarket, QuoteHistory, Tick
from v9711_live.execution.entry_timing import EntryTimings
from v9711_live.execution.session_entries import SessionEntryStats
from v9711_live import config as cfg
from v9711_live.execution.feedback_writer import FeedbackWriter
from v9711_live.execution.background_terminal import BackgroundTerminal
from v9711_live.execution.terminal import TradeTerminalView


class DisplayPriceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.market = DualMarket(['XUSDT','YUSDT'],Path(self.temp.name)/'unused.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=b'offline-presentation-secret-32-bytes',shards=1))
        self.stamp = int(time.time()*1000)
        for feed in self.market.quote_feeds:
            feed.group_connected(1)
        for symbol in self.market.symbols:
            self.market.update(symbol,'3',self.stamp)
            self.market.update_book(symbol,'1','2',self.stamp-20,1,
                relay_timing=(self.stamp,)*3+(20000,))
            self.market.update_direct_book(symbol,'2','2',self.stamp-10,1)
        self.drain()

    def drain(self):
        while not self.market.events.empty():
            item=self.market.events.get_nowait()
            self.market.decide(item,lambda _:None)
            self.market.events.task_done()

    def compare(self):
        clock = self.market._quote_clock()
        with patch.object(self.market,'_quote_clock',return_value=clock):
            expected = self.market.price_maps()
            healthy = self.market.healthy()
            direct = sum(self.market._admission_evidence(self.market.direct_book,s,0,clock,None)[0] is not None
                         for s in self.market.symbols)
            snapshot = self.market.presentation_prices()
        self.assertEqual(snapshot.views,expected)
        self.assertEqual(snapshot.healthy,healthy)
        self.assertEqual(snapshot.direct_book_fresh,direct)
        return snapshot

    def test_equivalent_with_rebound_equal_refresh_zero_quantity_and_retry_watermarks(self):
        self.compare()
        self.market.update_direct_book('XUSDT','2.5','2',self.stamp,2)  # Not processed by owner yet.
        self.compare()
        self.market.reject_entry_quotes('YUSDT')
        self.compare()
        self.drain()
        self.compare()
        self.market.update_direct_book('XUSDT','2.5','3',self.stamp+1,3)
        self.compare()
        self.market.update_direct_book('XUSDT','2.5','0',self.stamp+2,4)
        self.drain()
        self.compare()

    def test_age_generations_and_disconnections_match_and_send_does_not_use_display(self):
        frozen = self.compare()
        self.market.direct_book.group_failed(1,'test disconnect')
        self.compare()
        self.market.book.group_connected(1)
        self.compare()
        clock=self.market._quote_clock()
        for delta in (.2,61.):
            with patch.object(self.market,'_quote_clock',return_value=(clock[0]+delta,clock[1]+delta,clock[2]+delta*1e9)):
                self.compare()
        self.assertEqual(frozen.views[1]['XUSDT'],2.)
        self.assertEqual(self.market.send_quote('XUSDT')['selected'],3.)

    def test_one_lock_per_feed_and_metrics_reuses_scan(self):
        enters = {feed.source:0 for feed in self.market.quote_feeds}
        class CountLock:
            def __init__(self,feed):
                self.lock,self.source=feed._lock,feed.source
            def __enter__(self):
                enters[self.source]+=1
                return self.lock.__enter__()
            def __exit__(self,*args):
                return self.lock.__exit__(*args)
        for feed in self.market.quote_feeds:
            feed._lock=CountLock(feed)
        snapshot=self.market.presentation_prices()
        self.assertEqual(set(enters.values()),{1})
        with patch.object(self.market,'price_maps',side_effect=AssertionError('already scanned')), \
             patch.object(self.market,'_admission_evidence',side_effect=AssertionError('already counted')), \
             patch.object(self.market,'healthy',side_effect=AssertionError('already checked')):
            metrics=self.market.metrics(presentation=snapshot)
        self.assertEqual(metrics['entry_symbols'],2)
        self.assertEqual(metrics['bookTicker']['fresh_symbols'],2)

    def test_direct_mode_without_relay_matches_existing_maps(self):
        market=DualMarket(['XUSDT'],Path(self.temp.name)/'direct.json')
        market.group_connected(1)
        market.book.group_connected(1)
        market.update('XUSDT','3',self.stamp)
        market.update_book('XUSDT','2','2',self.stamp,1)
        while not market.events.empty():
            market.decide(market.events.get_nowait(),lambda _:None)
        self.assertEqual(market.presentation_prices().views,market.price_maps())
        self.assertIsNone(market.presentation_prices().direct_book_fresh)

    def test_chunk_yield_keeps_a_frozen_snapshot_and_receiver_locks_free(self):
        self.market.symbols = ['XUSDT', 'YUSDT']+[f'UNPRICED{i}' for i in range(62)]
        turns = []
        def checkpoint():
            for feed in self.market.quote_feeds:
                self.assertTrue(feed._lock.acquire(blocking=False))
                feed._lock.release()
            turns.append(True)
            if len(turns) == 1:
                # Real queued owner work is permitted here, but never feeds
                # back into the already frozen diagnostic price generation.
                self.market.update('XUSDT', '4', self.stamp+1)
                self.drain()
        snapshot = self.market.presentation_prices(checkpoint=checkpoint)
        self.assertEqual(len(turns), 2)
        self.assertEqual(snapshot.views[0]['XUSDT'], 3)
        self.assertEqual(self.market.prices()['XUSDT'], 4)
        with patch.object(self.market.book,'healthy',side_effect=AssertionError('duplicate health scan')), \
             patch.object(self.market.direct_book,'healthy',side_effect=AssertionError('duplicate health scan')):
            self.market.metrics(presentation=snapshot, checkpoint=checkpoint)

    def test_per_feed_health_snapshot_does_not_turn_a_disconnected_book_healthy(self):
        self.market.book.group_failed(1, 'offline test')
        snapshot = self.market.presentation_prices()
        metrics = self.market.metrics(presentation=snapshot)
        self.assertEqual(snapshot.feed_healthy, (True, False, True))
        self.assertTrue(metrics['healthy'])
        # Per-book health is consumed by metrics, not a new public schema.
        with patch.object(self.market.book, 'metrics', wraps=self.market.book.metrics) as relay, \
             patch.object(self.market.direct_book, 'metrics', wraps=self.market.direct_book.metrics) as direct:
            self.market.metrics(presentation=snapshot)
        self.assertFalse(relay.call_args.kwargs['stream_healthy'])
        self.assertTrue(direct.call_args.kwargs['stream_healthy'])


class DisplayTimingTests(unittest.TestCase):
    def test_quote_history_compacts_only_pre_order_view_and_ticks_keep_copy_semantics(self):
        history=QuoteHistory()
        history.set_limits({'XUSDT':dict(limit_price=1.)})
        for i in range(120):
            tick=Tick('XUSDT','1.01',1000+i,1_000_000+i,1,1,
                source=('tick','bid0','bookTicker')[i%3],received_epoch_ms=2000.+i,receive_seq=i)
            history.add(tick)
        self.assertEqual(len(history.snapshot('XUSDT',limit=96)),96)
        compact=history.snapshot('XUSDT',latest_per_source=True)
        self.assertEqual(len(compact),3)
        self.assertEqual([row['receive_seq'] for row in compact],[117,118,119])
        self.assertEqual(deepcopy(tick),tick)
        self.assertEqual(replace(tick,price='1.02').price,'1.02')
        self.assertFalse(hasattr(tick,'__dict__'))

    def test_session_entry_retention_is_bounded_and_late_fill_updates_totals(self):
        stats=SessionEntryStats(started_at=0.)
        chosen=None
        for i in range(17000):
            bar=180000+i*cfg.BAR_MS
            pid=f'position-{i}'
            if i == 16000:
                chosen=(bar,pid)
            stats.observe_signal(dict(signal_ready=True,signal_session_id='session',portfolio={},
                target_positions=[dict(symbol='XUSDT',position_id=pid,quantity=1.,
                    entry_bar_open_ms=bar,entry_available_ms=bar+cfg.BAR_MS)]),
                status='valid',now=(bar+cfg.BAR_MS+1)/1000)
        self.assertEqual(stats.snapshot()['signal_entries'],17000)
        self.assertEqual(stats.snapshot()['unfilled_entries'],17000)
        self.assertEqual(len(stats._entries),stats.MAX_RETAINED_ENTRIES)
        self.assertEqual(len(stats._retired),stats.MAX_RETIRED_IDENTITIES)
        bar,pid=chosen
        stats.observe_fill('XUSDT',dict(position_id=pid,entry_bar_open_ms=bar,
            client_order_id='late-owned-fill'),quantity=1.)
        snapshot=stats.snapshot()
        self.assertEqual(snapshot['trade_filled_entries'],1)
        self.assertEqual(snapshot['unfilled_entries'],16999)

    def test_recent_unfilled_details_remain_ordered_by_entry_time(self):
        stats=SessionEntryStats(started_at=0.)
        for bar in (540000, 180000):
            stats.observe_signal(dict(signal_ready=True,signal_session_id='session',portfolio={},
                target_positions=[dict(symbol='XUSDT',position_id=str(bar),quantity=1.,
                    entry_bar_open_ms=bar,entry_available_ms=bar+cfg.BAR_MS)]),
                status='valid',now=(bar+cfg.BAR_MS+1)/1000)
        rows=stats.snapshot(max_rows=1)['recent_unfilled_entries']
        self.assertEqual(rows[0]['entry_bar_open_ms'],540000)

    def test_signal_recent_trade_is_counted_once_and_miss_survives_bar_pruning(self):
        stats=SessionEntryStats(started_at=0.)
        entry=dict(symbol='XUSDT',position_id='session:XUSDT:180000:NEW',quantity=1.,
                   entry_bar_open_ms=180000,entry_available_ms=360000,strategy_leg='NEW')
        stats.observe_signal(dict(signal_ready=True,signal_session_id='session',portfolio={},
            target_positions=[entry]),status='valid',now=361.)
        closed=dict(entry,exit_available_ms=540000)
        snapshot=dict(signal_ready=True,signal_session_id='session',
            portfolio={'recent_trades':[closed]},target_positions=[])
        stats.observe_signal(snapshot,status='valid',now=541.)
        stats.prune_before_bar(360000)
        for _ in range(5):
            stats.observe_signal(snapshot,status='valid',now=541.)
        result=stats.snapshot()
        self.assertEqual((result['signal_entries'],result['unfilled_entries']),(1,1))
        self.assertEqual(len(result['recent_unfilled_entries']),1)
        self.assertEqual(result['recent_unfilled_entries'][0]['position_id'],entry['position_id'])
        self.assertEqual(len(stats._entries),0)
        self.assertEqual(result['retained_unfilled_diagnostics'],1)
        stats.observe_fill('XUSDT',dict(position_id=entry['position_id'],entry_bar_open_ms=180000,
            strategy_leg='NEW',client_order_id='late-fill'),quantity=1.)
        result=stats.snapshot()
        self.assertEqual((result['signal_entries'],result['trade_filled_entries'],result['unfilled_entries']),
                         (1,1,0))
        self.assertEqual(result['recent_unfilled_entries'],[])

    def test_completed_miss_freezes_order_attempts_before_timing_prune(self):
        stats=SessionEntryStats(started_at=0.)
        entry=dict(symbol='JCTUSDT',position_id='session:JCTUSDT:180000:BASE',quantity=1.,
            entry_bar_open_ms=180000,entry_available_ms=360000,strategy_leg='BASE')
        stats.observe_signal(dict(signal_ready=True,signal_session_id='session',portfolio={},
            target_positions=[entry]),status='valid',now=361.)
        stats.timings.register('JCTUSDT','cid-jct',dict(order_bar_open_ms=180000,
            strategy_leg='BASE',limit_price=1.),session_id='session')
        stats.timings.mark_at('cid-jct','send',1_000_000,1.)
        closed=dict(entry,exit_available_ms=540000)
        stats.observe_signal(dict(signal_ready=True,signal_session_id='session',
            portfolio={'recent_trades':[closed]},target_positions=[]),status='valid',now=541.)
        stats.observe_owned_state({}, {})
        stats.timings.prune_before_bar(360000)
        detail=stats.snapshot()['recent_unfilled_entries'][0]
        self.assertEqual(detail['order_attempts']['ordinary']['registered'],1)
        self.assertEqual(detail['order_attempts']['ordinary']['sent'],1)
        self.assertEqual(detail['order_attempts']['ordinary']['latest_id'],'cid-jct')
        with patch.object(stats,'_detail',side_effect=AssertionError('completed miss recalculated')):
            for _ in range(5):
                self.assertIs(stats.snapshot()['recent_unfilled_entries'][0],detail)

    def test_completed_miss_does_not_freeze_while_matching_order_is_tracked(self):
        stats=SessionEntryStats(started_at=0.)
        entry=dict(symbol='JCTUSDT',position_id='session:JCTUSDT:180000:BASE',quantity=1.,
            entry_bar_open_ms=180000,entry_available_ms=360000,strategy_leg='BASE')
        stats.observe_signal(dict(signal_ready=True,signal_session_id='session',portfolio={},
            target_positions=[entry]),status='valid',now=361.)
        closed=dict(entry,exit_available_ms=540000)
        stats.observe_signal(dict(signal_ready=True,signal_session_id='session',
            portfolio={'recent_trades':[closed]},target_positions=[]),status='valid',now=541.)
        active_order=dict(symbol='JCTUSDT',order_bar_open_ms=180000,strategy_leg='BASE',
            accounted_entry_qty=0.)
        stats.observe_owned_state({}, {'cid':active_order})
        self.assertNotIn(('JCTUSDT','180000:BASE'),stats._archived_unfilled)
        stats.observe_owned_state({}, {})
        self.assertIn(('JCTUSDT','180000:BASE'),stats._archived_unfilled)

    def test_session_entry_pruning_uses_expired_inactive_index(self):
        stats=SessionEntryStats(started_at=0.)
        entries=[dict(symbol=f'X{i}USDT',position_id=f'entry-{i}',quantity=1.,
            entry_bar_open_ms=180000+i*180000,entry_available_ms=360000+i*180000)
            for i in range(3)]
        for entry in entries:
            stats.observe_signal(dict(signal_ready=True,signal_session_id='session',portfolio={},
                target_positions=[entry]),status='valid',now=entry['entry_available_ms']/1000+1)
            stats.observe_signal(dict(signal_ready=True,signal_session_id='session',portfolio={},
                target_positions=[]),status='valid',now=entry['entry_available_ms']/1000+2)
        original=stats._entries

        class CountingEntries(type(original)):
            iterations=0
            def items(self):
                self.iterations+=1
                return super().items()

        tracked=CountingEntries(original)
        stats._entries=tracked
        self.assertEqual(stats.prune_before_bar(540000),2)
        self.assertEqual(tracked.iterations,0)
        self.assertEqual(len(stats._entries),1)
        self.assertEqual(stats.prune_before_bar(540000),0)
        self.assertEqual(tracked.iterations,0)
        self.assertEqual(stats.prune_before_bar(720000),1)
        self.assertEqual(tracked.iterations,0)
        self.assertEqual(len(stats._entries),0)

    def test_active_entry_is_not_pruned_and_reactivation_invalidates_old_heap_row(self):
        stats=SessionEntryStats(started_at=0.)
        entry=dict(symbol='XUSDT',position_id='entry',quantity=1.,entry_bar_open_ms=180000,
                   entry_available_ms=360000)
        active=dict(signal_ready=True,signal_session_id='session',portfolio={},target_positions=[entry])
        inactive=dict(signal_ready=True,signal_session_id='session',portfolio={},target_positions=[])
        stats.observe_signal(active,status='valid',now=361.)
        stats.prune_before_bar(900000)
        self.assertIn(('XUSDT','180000:'),stats._entries)
        stats.observe_signal(inactive,status='valid',now=362.)
        stats.observe_signal(active,status='valid',now=363.)
        stats.observe_signal(inactive,status='valid',now=364.)
        self.assertEqual(stats.prune_before_bar(1080000),1)
        self.assertEqual(stats._entries,{})

    def test_signal_restart_identity_does_not_count_same_model_bar_twice(self):
        stats=SessionEntryStats(started_at=0.)
        original=dict(symbol='XUSDT',position_id='old-session:XUSDT:180000:NEW',quantity=1.,
                      entry_bar_open_ms=180000,entry_available_ms=360000,strategy_leg='NEW')
        stats.observe_signal(dict(signal_ready=True,signal_session_id='old-session',portfolio={},
            target_positions=[original]),status='valid',now=361.)
        restarted=dict(original,position_id='new-session:XUSDT:180000:NEW')
        stats.observe_signal(dict(signal_ready=True,signal_session_id='new-session',portfolio={},
            target_positions=[restarted]),status='valid',now=361.)
        self.assertEqual((stats.snapshot()['signal_entries'],stats.snapshot()['unfilled_entries']),(1,1))
        stats.observe_fill('XUSDT',dict(position_id=restarted['position_id'],entry_bar_open_ms=180000,
            strategy_leg='NEW',client_order_id='late-owned-fill'),quantity=1.)
        self.assertEqual((stats.snapshot()['trade_filled_entries'],stats.snapshot()['unfilled_entries']),(1,0))

    def test_same_signal_revision_is_not_rescanned_until_a_trade_confirmation_is_due(self):
        stats=SessionEntryStats(started_at=0.)
        closed=dict(symbol='XUSDT',position_id='session:XUSDT:180000:NEW',quantity=1.,
                    entry_bar_open_ms=180000,entry_available_ms=360000,exit_available_ms=540000,
                    strategy_leg='NEW')
        snapshot=dict(signal_ready=True,signal_session_id='session',signal_revision=7,
            portfolio={'recent_trades':[closed]},target_positions=[])
        with patch.object(stats,'_entry',wraps=stats._entry) as parse:
            stats.observe_signal(snapshot,status='valid',now=500.)
            self.assertEqual(parse.call_count,1)
            stats.observe_signal(snapshot,status='valid',now=530.)
            self.assertEqual(parse.call_count,1)
            stats.observe_signal(snapshot,status='valid',now=541.)
            self.assertEqual(parse.call_count,2)
            self.assertEqual(stats.snapshot()['signal_entries'],1)
            stats.observe_signal(snapshot,status='valid',now=542.)
            self.assertEqual(parse.call_count,2)

    def test_old_error_survives_detail_eviction_in_bounded_error_ring(self):
        timings=EntryTimings()
        row=dict(order_bar_open_ms=180000)
        timings.register('XUSDT','old',row,session_id='session')
        timings.outcome('old',status='SUBMIT_REJECTED',submit_error_category='local',submit_error='test')
        self.assertEqual(len(timings.recent_errors()),1)
        for i in range(2050):
            timings.register('XUSDT',f'next_{i}',row,session_id='session')
        self.assertEqual(len(timings._rows),2048)
        self.assertEqual(timings.recent_errors()[0]['client_order_id'],'old')
        self.assertEqual(timings.recent_errors()[0]['submit_error'],'test')
        self.assertEqual(timings.recent_errors()[0]['current_status'],'SUBMIT_REJECTED')
        self.assertEqual(timings.summary()['samples'],0)

    def test_unrelated_skip_does_not_rebuild_old_miss_but_matching_skip_and_fill_do(self):
        stats=SessionEntryStats(started_at=0.)
        stats.observe_signal(dict(signal_ready=True,signal_session_id='session',portfolio={},
            target_positions=[dict(symbol='XUSDT',quantity=1.,entry_bar_open_ms=180000,
                                   entry_available_ms=360000)]),status='valid',now=361.)
        first=stats.snapshot()
        with patch.object(stats,'_detail',wraps=stats._detail) as details:
            for i in range(100):
                stats.timings.skipped('YUSDT',dict(order_bar_open_ms=180000),'session',str(i%2))
                self.assertIs(stats.snapshot(),first)
            details.assert_not_called()
        stats.timings.skipped('XUSDT',dict(order_bar_open_ms=180000),'session','new-reason')
        self.assertIsNot(stats.snapshot(),first)
        self.assertEqual(stats.snapshot()['recent_unfilled_entries'][0]['order_attempts']['last_skip'],'new-reason')
        stats.observe_fill('XUSDT',dict(client_order_id='cid',entry_bar_open_ms=180000),quantity=1.)
        self.assertEqual(stats.snapshot()['unfilled_entries'],0)

    def test_skip_revision_index_is_bounded_and_eviction_invalidates_old_detail(self):
        timings=EntryTimings()
        entry=dict(symbol='XUSDT',entry_bar_open_ms=180000,signal_session_id='session')
        timings.skipped('XUSDT',dict(order_bar_open_ms=180000),'session','old')
        before=timings.diagnostic_revision([entry])
        for i in range(8200):
            timings.skipped(f'Y{i}USDT',dict(order_bar_open_ms=180000),'session','reason')
        self.assertLessEqual(len(timings._skip_plan_versions),8192)
        self.assertNotEqual(timings.diagnostic_revision([entry]),before)

    def test_worker_timing_change_during_detail_copy_is_seen_on_next_snapshot(self):
        stats=SessionEntryStats(started_at=0.)
        stats.observe_signal(dict(signal_ready=True,signal_session_id='session',portfolio={},
            target_positions=[dict(symbol='XUSDT',quantity=1.,entry_bar_open_ms=180000,
                                   entry_available_ms=360000)]),status='valid',now=361.)
        stats.timings.register('XUSDT','cid',dict(order_bar_open_ms=180000),session_id='session')
        original=stats._detail
        def changed(entry):
            value=original(entry)
            stats.timings.mark_at('cid','send',3_000_000,3.)
            return value
        with patch.object(stats,'_detail',side_effect=changed):
            first=stats.snapshot()
        second=stats.snapshot()
        self.assertIsNot(first,second)
        self.assertEqual(second['recent_unfilled_entries'][0]['first_order_timing']['send_epoch_ms'],3.)

    def test_skip_changes_do_not_resort_unchanged_send_latencies(self):
        timings=EntryTimings()
        row=dict(order_bar_open_ms=180000,strategy_leg='NEW')
        timings.register('XUSDT','cid',row,session_id='session')
        timings.mark_at('cid','received',1_000_000,1.)
        timings.mark_at('cid','send',3_000_000,3.)
        first=timings.summary()
        revision=timings.revision
        for i in range(100):
            timings.skipped('YUSDT',row,'session',f'reason-{i%2}')
            self.assertIs(timings.summary(),first)
        self.assertGreater(timings.revision,revision)
        timings.mark_at('cid','response',4_000_000,4.)
        self.assertIsNot(timings.summary(),first)
        timings.register('XUSDT','second',row,session_id='session')
        timings.mark_at('second','received',1_000_000,1.)
        timings.mark_at('second','send',5_000_000,5.)
        self.assertEqual(timings.summary()['max_ms'],4.)

    def test_feedback_and_terminal_share_one_detached_encoding(self):
        with tempfile.TemporaryDirectory() as directory:
            writer=FeedbackWriter(Path(directory)/'feedback.json')
            observed,done={},threading.Event()
            view=Mock(min_refresh_seconds=15.)
            def rendered(**kwargs):
                observed.update(kwargs)
                done.set()
            view.render.side_effect=rendered
            terminal=BackgroundTerminal(view)
            try:
                payload=dict(positions=dict(XUSDT=dict(quantity=2.)))
                encoded=writer.submit(payload)
                payload['positions']['XUSDT']['quantity']=9.
                with patch('v9711_live.execution.background_terminal.json.dumps',side_effect=AssertionError('already encoded')):
                    self.assertTrue(terminal.render_encoded(encoded))
                    self.assertFalse(terminal.render_encoded(encoded))
                self.assertTrue(done.wait(1.))
                self.assertEqual(observed['positions']['XUSDT']['quantity'],2.)
                self.assertEqual(json.loads(encoded)['positions']['XUSDT']['quantity'],2.)
            finally:
                terminal.close()
                writer.close()

    def test_throttled_terminal_never_encodes_a_display_key(self):
        view=TradeTerminalView(min_refresh_seconds=15.)
        view.last_render=10.
        with patch.object(view,'_key',side_effect=AssertionError('not due')):
            self.assertFalse(view.render(now=11.,positions={}))


if __name__ == '__main__':
    unittest.main()
