"""Offline before/after CPU work: three feeds, real dual owner, exact account reads.

No live sockets or orders. Temporary ledgers and account SQLite only. This
measures local processing capacity, not exchange/network latency guarantees.
"""
import argparse
import cProfile
from contextlib import contextmanager
import gc
import json
import logging
from pathlib import Path
import queue
import statistics
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import patch

from collectors.binance_account_stream import AccountStore
from tests import test_dual_trade as fixture
from tests.benchmark_ws_diagnostics import baseline_module
from v9711_live import config as cfg
from v9711_live.execution import dual_follow, dual_rotation, dual_trade, stream, ws_market


@contextmanager
def profile(path):
    if path is None:
        yield
        return
    capture=cProfile.Profile()
    capture.enable()
    try:
        yield
    finally:
        capture.disable()
        capture.dump_stats(str(path))


@contextmanager
def production_gil():
    previous=sys.getswitchinterval()
    sys.setswitchinterval(.001)
    try:
        yield
    finally:
        sys.setswitchinterval(previous)


def feedback_case(case, market, runs, profile_path):
    """Actual feedback work, three feeds/700 coins/8 groups; no live requests."""
    samples = []
    # Keep all existing quotes at the same age across rounds. This benchmark
    # measures repeated CPU work, not whether a quiet quote expires mid-run.
    with patch.object(market, '_quote_clock', return_value=market._quote_clock()), production_gil(), profile(profile_path):
        for _ in range(runs):
            case.trade._dual_last_feedback = 0
            began = time.perf_counter()
            case.trade.step(now=case.case.now)
            samples.append((time.perf_counter()-began)*1000)
    shown = case.trade.view.render.call_args.kwargs
    assert len(case.trade.tracked) == 16 and len(case.batches) == 8
    assert shown['ws_direct']['entry_symbols'] == 700
    assert shown['entry_diagnostics']['priced_executable'] == 1400
    return dict(case='feedback', runs=runs, symbols=700, pending_legs=16,
        median_ms=round(statistics.median(samples),3),
        p99_ms=round(sorted(samples)[int((len(samples)-1)*.99)],3),
        snapshot=dict(entry_symbols=shown['ws_direct']['entry_symbols'],
            priced_templates=shown['entry_diagnostics']['priced_executable'],
            pending_groups=shown['pending_group_count'], gross_exposure=shown['gross_exposure']))


def owner_case(trade_class, market_class, frames, scenario, profile_path=None, rate=0, *,
               shock_symbols=0, socket_load=False, wire_clock=False, rapid=False):
    with patch.object(fixture,'DualTrade',trade_class):
        case=fixture.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        case.setUp()
    try:
        case.case.stack.enter_context(patch('time.time',lambda:case.case.now))
        symbols=[f'N{i}USDT' for i in range(700)]
        cfg.SYMBOLS_FILE.write_text('\n'.join(symbols))
        cfg.EXCHANGE_INFO_CACHE_FILE.write_text(json.dumps({'symbols':{
            s:dict(tick='.001',step='1',min_qty='1',min_notional='5') for s in symbols}}))
        market=market_class(symbols,case.case.root/'unused.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=b'offline-benchmark-secret-32-bytes!!',shards=2))
        case.trade.market=market
        market.events.enable_ingress_screening()
        for feed in market.quote_feeds:
            for group in feed.generation:
                feed.group_connected(group)
        def drain():
            count=0
            while not market.events.empty():
                event=market.events.get_nowait()
                if event is None:
                    case.trade._drain_network()
                else:
                    market.decide(event,case.trade.on_tick)
                    count+=1
                market.events.task_done()
            return count
        drain()
        case.publish(symbols)
        # Equivalent immutable signal handoff; exclude fixture Mock/stat calls
        # from the hot loop. Production background reader does its I/O elsewhere.
        case.trade._desired_reader=SimpleNamespace(read=lambda:case.payload,revision=1,last_read_status='ok')
        case.trade.step(now=case.case.now)
        stamp=int(case.case.now*1000)
        for s in symbols:
            market.update(s,'1.03',stamp)
            market.update_book(s,'1.03','2',stamp,1)
            market.update_direct_book(s,'1.03','2',stamp,1)
            drain()
        for s in symbols[:8]:
            case.event(s,1.01)
        if scenario == 'feedback':
            return feedback_case(case, market, frames, profile_path)
        assert len(case.trade.tracked)==16
        if scenario == 'held_hot':
            for symbol in symbols[:2]:
                cid,row=next((cid,row) for cid,row in case.trade.tracked.items()
                             if row['symbol']==symbol and row['strategy_leg']=='NEW')
                result=dict(case.orders[cid],status='FILLED',executedQty=str(row['qty']),
                            avgPrice=str(row['submitted_limit_price']))
                case.orders[cid]=result
                case.trade._entry_result(cid,result)
            assert len(case.trade.positions)==2
        if scenario == 'vacancy_rejected':
            for cid,row in list(case.trade.tracked.items()):
                if row['symbol']=='N7USDT':
                    result=dict(case.orders[cid],status='CANCELED')
                    case.orders[cid]=result
                    case.trade._entry_result(cid,result)
            assert len(case.trade.dual_book.pending_groups())==7
        if scenario == 'pending_unrelated':
            market.update('N8USDT','1.005',stamp)
            while not market.events.empty():
                event=market.events.get_nowait()
                market.decide(event,lambda _:None)
                market.events.task_done()
            quote=market.admission_quote('N8USDT')
            case.trade._dual_admission_ceiling('N8USDT',case.trade._dual_templates['N8USDT'],quote,
                dict(case.trade._dual_prices(),N8USDT=quote['selected']),case.case.now)
            assert case.trade.ledger.state['dual_pending_rotation']['victim']=='N7USDT'
            # Real reservation, held by the original account gate; all measured
            # updates belong to other existing coins, not this challenger/victim.
            case.trade._account_deadline=0.
        expected_pending=len(case.trade.tracked)
        initial={key:sum(feed.counts.get(key,0) for feed in market.quote_feeds)
                 for key in ('received','decided','screened_far','rejected_backlog','overflow')}
        if rapid:
            # Keep transaction times monotonic relative to the fixture seed.
            # Only the lag E -> recv varies in this synthetic burst replay.
            case.case.now += .030
        raws=[]
        expected_shocks=0
        hot = scenario in ('owned_hot','held_hot')
        for i in range(frames):
            index=(i%7 if scenario=='pending_unrelated' else
                   8+i%692 if scenario=='vacancy_rejected' else i%(8 if hot else 700))
            value=(1.02 if scenario=='vacancy_rejected' else
                1.01 if index<8 or scenario=='broad_near' else 1.03)+(i//(692 if scenario=='vacancy_rejected'
                    else 8 if hot else 700)%2)*.0001
            if shock_symbols and index >= 8:
                shock = index < 8+shock_symbols and (i//700)%2 == 1
                value = (1.026 if rapid else 1.011) if shock else 1.04
                expected_shocks += int(shock)
            raws.append(json.dumps(dict(s=symbols[index],p=str(value),b=str(value),B='2',E=stamp,T=stamp,u=i+2)))
        clock=patch.object(time,'monotonic_ns',time.perf_counter_ns)
        delays=[]
        if rapid:
            if not rate or not socket_load:
                raise ValueError('rapid replay needs paced direct feeds')
            # The fixture freezes epoch time, but ingestion subtracts real
            # time spent parsing. Run both clocks together for this replay.
            def replay_epoch():
                return case.case.now + (time.perf_counter()-began)
        if socket_load:
            from v9711_live.execution.ws_load import SocketLoad
            for feed in (market, market.direct_book):
                feed._socket_load = SocketLoad(feed)
        last_high = {}
        timed_sweeps = 0
        def ingest(i,raw):
            nonlocal timed_sweeps
            if socket_load or wire_clock:
                wire = time.monotonic_ns()
            row=json.loads(raw)
            if rapid:
                lag = 25 if row['p']=='1.026' else 3
                epoch_ms = round((case.case.now + (wire/1e9-began))*1000)
                row['T'], row['E'] = epoch_ms-30, epoch_ms-lag
                if i%3 == 0:
                    if row['p']=='1.04':
                        last_high[row['s']] = row['T']
                    elif row['p']=='1.026' and row['T']-last_high.get(row['s'],0) <= 100:
                        timed_sweeps += 1
            source=i%3
            if (socket_load or wire_clock) and source != 1:
                feed = market if not source else market.direct_book
                s = row['s']
                feed._last_wire_ns = wire
                if socket_load:
                    feed._socket_load.parsed_ns = time.monotonic_ns() if i%128 == 0 else 0
                    if not feed._socket_load.route(s, feed.group_for[s], row['u'], stamp, row['p'], ()):
                        raise AssertionError('unexpected socket route')
            if source==0 and rapid:
                market.update(row['s'],row['p'],row['T'],event_time_ms=row['E'],trade_qty='2.5',buyer_maker=True)
            elif source==0:
                market.update(row['s'],row['p'],row['T'],event_time_ms=row['E'])
            elif source==1:
                market.update_book(row['s'],row['b'],row['B'],row['T'],row['u'],event_time_ms=row['E'])
            else:
                market.update_direct_book(row['s'],row['b'],row['B'],row['T'],row['u'],event_time_ms=row['E'])
        with clock,production_gil(),profile(profile_path):
            began,cpu=time.perf_counter(),time.process_time()
            if rapid:
                case.case.stack.enter_context(patch.object(time,'time',replay_epoch))
            if rate:
                done,errors=threading.Event(),[]
                def produce():
                    try:
                        for i,raw in enumerate(raws):
                            if i%32==0:
                                done.wait(max(0.,began+i/rate-time.perf_counter()))
                                if rapid and time.time()-case.payload['generated_at_epoch'] >= .5:
                                    # Keep publishing the same bar while the replay clock advances.
                                    now = time.time()
                                    case.payload = dict(case.payload, generated_at_epoch=now, expires_at_epoch=now+30)
                                    case.trade._desired_reader.revision += 1
                            ingest(i,raw)
                    except Exception as exc:
                        errors.append(repr(exc))
                    finally:
                        done.set()
                producer=threading.Thread(target=produce,name='offline-feed-producer')
                producer.start()
                try:
                    while not done.is_set() or not market.events.empty():
                        try:
                            event=market.events.get(timeout=.01)
                        except queue.Empty:
                            continue
                        if event is None:
                            case.trade._drain_network()
                        else:
                            market.decide(event,case.trade.on_tick)
                            delays.append((time.perf_counter_ns()-event.received_ns)/1e6)
                        market.events.task_done()
                finally:
                    producer.join()
                assert not errors,errors
            else:
                for i,raw in enumerate(raws):
                    ingest(i,raw)
                    drain()
            elapsed,cpu=time.perf_counter()-began,time.process_time()-cpu
        counters={key:sum(feed.counts.get(key,0) for feed in market.quote_feeds)-initial[key] for key in initial}
        assert counters['received']==frames
        if not rate:
            assert not counters['overflow'] and not counters['rejected_backlog']
        assert len(case.trade.tracked)==expected_pending and len(case.batches)==8
        delays.sort()
        return dict(case=scenario,frames=frames,expected_shocks=expected_shocks,timed_sweeps=timed_sweeps,
            elapsed_s=round(elapsed,4),cpu_s=round(cpu,4),frames_per_second=round(frames/elapsed),
            counters=counters,pending_legs=expected_pending,position_legs=len(case.trade.positions),
            groups=len(case.trade.dual_book.pending_groups()),target_rate=rate,
            receive_to_owner_finished_p99_ms=round(delays[int((len(delays)-1)*.99)],3) if delays else None,
            receive_to_owner_finished_max_ms=round(delays[-1],3) if delays else None,
            pressure_replaced=getattr(market.events,'pressure_replaced',0),
            pressure_replayed=getattr(market.events,'pressure_replayed',0),
            queue_peak=market.events.peak)
    finally:
        case.doCleanups()


def account_case(view_class, reads, history, profile_path=None):
    with tempfile.TemporaryDirectory() as directory:
        store=AccountStore(Path(directory))
        try:
            store.status(mode='live',ready=True,connected=True)
            store.export()
            view=view_class(Path(directory))
            now=int(time.time()*1000)
            cid=cfg.ORDER_CLIENT_PREFIX+'_entry_benchmark'
            payload=json.dumps(dict(symbol='XUSDT',order_id=1,client_order_id=cid,status='NEW',
                original_quantity=2,executed_quantity=0,updated_at_ms=now))
            store.db.execute('INSERT INTO orders VALUES (?,?,?)',('XUSDT:1',now,payload))
            store.db.commit()
            for i in range(history):
                view._lite_fills[(f'OLD{i}USDT',str(i+2),f'{cid}_{i}')]=dict()
            view.lookup_order(symbol='XUSDT',order_id=1,client_order_id=cid)
            with profile(profile_path):
                began,cpu=time.perf_counter(),time.process_time()
                for _ in range(reads):
                    result=view.lookup_order(symbol='XUSDT',order_id=1,client_order_id=cid)
                    assert result['clientOrderId']==cid and result['executedQty']==0
                elapsed,cpu=time.perf_counter()-began,time.process_time()-cpu
            return dict(case='exact_account',reads=reads,history=history,elapsed_s=round(elapsed,4),
                cpu_s=round(cpu,4),us_per_read=round(elapsed/reads*1e6,2))
        finally:
            store.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline',default='dcd79ec')
    parser.add_argument('--frames',type=int,default=21000)
    parser.add_argument('--reads',type=int,default=200)
    parser.add_argument('--history',type=int,default=5000)
    parser.add_argument('--repeats',type=int,default=3)
    parser.add_argument('--rate',type=int,default=0,help='open-loop frames/sec in a separate producer thread')
    parser.add_argument('--cases',nargs='+',choices=('mixed_pool','owned_hot','held_hot','broad_near','exact_account','feedback',
        'vacancy_rejected','pending_unrelated'),
        default=['mixed_pool','owned_hot','broad_near','exact_account'])
    parser.add_argument('--profile-dir',type=Path)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    if min(args.frames,args.reads,args.repeats)<1 or args.history<0 or args.rate<0:
        parser.error('positive work counts required')
    if args.rate and args.profile_dir:
        parser.error('profile serial CPU and open-loop pressure separately')
    if args.rate and 'feedback' in args.cases:
        parser.error('feedback is a serial presentation benchmark; omit --rate')
    if args.profile_dir:
        args.profile_dir.mkdir(parents=True,exist_ok=True)
    old_follow=baseline_module('v9711_live.execution._baseline_dual_hot_follow','v9711_live/execution/dual_follow.py',args.baseline)
    old_rotation=baseline_module('v9711_live.execution._baseline_dual_hot_rotation','v9711_live/execution/dual_rotation.py',args.baseline)
    # The trade class binds its mixin at import. Keep baseline normalization
    # work at the requested revision instead of inheriting today's mixin.
    with patch.object(dual_follow,'DualFollowMixin',old_follow.DualFollowMixin), \
         patch.object(dual_rotation,'DualRotationMixin',old_rotation.DualRotationMixin):
        old_trade=baseline_module('v9711_live.execution._baseline_dual_hot_trade','v9711_live/execution/dual_trade.py',args.baseline)
    old_market=baseline_module('v9711_live.execution._baseline_dual_hot_market','v9711_live/execution/ws_market.py',args.baseline)
    old_stream=baseline_module('v9711_live.execution._baseline_dual_hot_stream','v9711_live/execution/stream.py',args.baseline)
    logging.disable(logging.CRITICAL)
    rows=[]
    for iteration in range(args.repeats):
        versions=[('before',old_trade.DualTrade,old_market.DualMarket,old_stream.AccountStreamView),
                  ('after',dual_trade.DualTrade,ws_market.DualMarket,stream.AccountStreamView)]
        if iteration%2:
            versions.reverse()
        for label,trade_class,market_class,view_class in versions:
            for case in args.cases:
                gc.collect()
                path=args.profile_dir/f'{label}_{case}_{iteration+1}.prof' if args.profile_dir else None
                result=(account_case(view_class,args.reads,args.history,path) if case=='exact_account' else
                        owner_case(trade_class,market_class,args.frames,case,path,args.rate))
                if label=='after' and args.rate and case!='exact_account':
                    assert not result['counters']['overflow'] and not result['counters']['rejected_backlog'],result
                rows.append(dict(version=label,iteration=iteration+1,**result))
                print(json.dumps(rows[-1]),flush=True)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(dict(baseline=args.baseline,rows=rows,
        gil_switch_seconds=.001,
        scope='offline local CPU; frame cases parse synthetic three-feed JSON through the actual dual owner; '
              'feedback repeats complete presentation with three feeds, 700 coins and eight resting paired groups; '
              'temporary ledger/SQLite, simulated account/signal inputs; no TLS, network or broker latency'),indent=2)+'\n',encoding='utf-8')


if __name__=='__main__':
    main()
