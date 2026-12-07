"""Sustained synthetic three-feed load with mature diagnostics and real feedback I/O.

No live network/account/order calls. Fixed valid bar and simulated exact ACKs;
quote monotonic clocks, producer/owner threads and output writers are real.
"""
import argparse
import ctypes
import gc
import json
import logging
import os
from pathlib import Path
import queue
import statistics
import threading
import time
import tracemalloc
from unittest.mock import patch

from tests import benchmark_dual_hotpath as hot
from tests.benchmark_ws_diagnostics import baseline_module
from v9711_live import config as cfg
from v9711_live.execution import dual_trade, ws_market, stream, session_entries, runner
from v9711_live.execution.background_terminal import BackgroundTerminal
from v9711_live.execution.feedback_writer import FeedbackWriter
from v9711_live.execution.terminal import TradeTerminalView
from v9711_live.execution.entry_timing import EntryTimings


def current_rss_bytes():
    if os.name == 'nt':
        from ctypes import wintypes
        class ProcessMemoryCounters(ctypes.Structure):
            _fields_ = [('cb', wintypes.DWORD), ('PageFaultCount', wintypes.DWORD),
                ('PeakWorkingSetSize', ctypes.c_size_t), ('WorkingSetSize', ctypes.c_size_t),
                ('QuotaPeakPagedPoolUsage', ctypes.c_size_t), ('QuotaPagedPoolUsage', ctypes.c_size_t),
                ('QuotaPeakNonPagedPoolUsage', ctypes.c_size_t), ('QuotaNonPagedPoolUsage', ctypes.c_size_t),
                ('PagefileUsage', ctypes.c_size_t), ('PeakPagefileUsage', ctypes.c_size_t)]
        counters = ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        get_info = ctypes.WinDLL('psapi', use_last_error=True).GetProcessMemoryInfo
        get_info.argtypes = (wintypes.HANDLE, ctypes.POINTER(ProcessMemoryCounters), wintypes.DWORD)
        get_info.restype = wintypes.BOOL
        process = ctypes.windll.kernel32.GetCurrentProcess()
        ok = get_info(process, ctypes.byref(counters), counters.cb)
        return int(counters.WorkingSetSize) if ok else None
    if os.path.exists('/proc/self/statm'):
        with open('/proc/self/statm', encoding='ascii') as statm:
            resident_pages = int(statm.read().split()[1])
        return resident_pages * os.sysconf('SC_PAGE_SIZE')
    return None


def memory_case(market_module, timing_class, compact):
    history=market_module.QuoteHistory()
    history.set_limits({'XUSDT':dict(limit_price=1.)})
    tick=None
    for i in range(120):
        tick=market_module.Tick('XUSDT','1.01',1000+i,1_000_000+i,1,1,
            source=('tick','bid0','bookTicker')[i%3],received_epoch_ms=2000.+i,receive_seq=i)
        history.add(tick)
    gc.collect()
    tracemalloc.start()
    try:
        timings=timing_class()
        began=time.perf_counter()
        for i in range(512):
            result=timings.skipped(f'X{i}USDT',dict(order_bar_open_ms=180000),'session','no_quote',
                details_factory=lambda:dict(quote_history=history.snapshot('XUSDT',limit=96,
                    **(dict(latest_per_source=True) if compact else {}))))
        del result
        retained,peak=tracemalloc.get_traced_memory()
        return dict(plans=512,retained_bytes=retained,peak_bytes=peak,
            retained_quote_rows=sum(len(e['no_quote']['quote_history']) for e in timings._skip_evidence.values()),
            capture_seconds=round(time.perf_counter()-began,3),
            tick_shallow_bytes=__import__('sys').getsizeof(tick)+
                (__import__('sys').getsizeof(tick.__dict__) if hasattr(tick,'__dict__') else 0))
    finally:
        tracemalloc.stop()


def run_case(case, market, *, seconds, rate, label, mirror=False, trace_tail=0.):
    trade, stats = case.trade, case.trade.session_entries
    # The fixture uses Mocks for assertions; avoid retaining per-loop call history.
    trade._stream_health = lambda: dict(fresh=True, age_seconds=0)
    trade.client.query_exact_order = lambda ledger, **kw: (None, False)
    stats.started_at = case.case.bar/1000-181
    targets=[dict(symbol=f'OLD{i}USDT',quantity=1.,entry_bar_open_ms=case.case.bar-180000,
        entry_available_ms=case.case.bar) for i in range(12)]
    stats.observe_signal(dict(signal_ready=True,signal_session_id='old',portfolio={},target_positions=targets),
        status='valid',now=case.case.now)
    history=[dict(source='bookTicker',price='1.01',quantity='2',event_time_ms=case.case.bar,
        exchange_time_ms=case.case.bar,receive_time_epoch_ms=case.case.now*1000,
        relay_timing=None) for _ in range(96)]
    for target in targets:
        stats.timings.skipped(target['symbol'],dict(order_bar_open_ms=target['entry_bar_open_ms']),
            'old','no_quote',details_factory=lambda:dict(quote_history=history))
    stages=('received','event_received','dequeued','decision','registered','worker','write_started',
        'prepared','written','synced','persisted','durable','socket_entered','socket_ready','checked',
        'encoded','send','response','owner_ack')
    for i in range(512):
        cid=f'old_cid_{i}'
        stats.timings.register('DONEUSDT',cid,dict(order_bar_open_ms=case.case.bar),session_id='old')
        for index,stage in enumerate(stages):
            stats.timings.mark_at(cid,stage,index*1_000_000,case.case.now*1000+index)
    trade.ledger.enable_background(incremental=True)
    trade._feedback_writer=FeedbackWriter(case.case.root/'benchmark_feedback.json')
    view=TradeTerminalView(min_refresh_seconds=15.)
    view.render=lambda **fields:view._format({k:v for k,v in fields.items() if k!='force'})
    trade._background_terminal=BackgroundTerminal(view)
    trade.view=trade._background_terminal
    # Production equal-price trade wake policy; all price transitions remain.
    market.coalesce_equal_trades=True
    stop,errors=threading.Event(),[]
    samples,windows,mirror_samples,memory_samples=[],[],[],[]
    trace_start=None
    trace_before=None
    trace_diff=[]
    start=time.perf_counter()
    def memory_sample(elapsed):
        memory_samples.append(dict(
            through_seconds=round(elapsed,1),
            rss_bytes=current_rss_bytes(),
            quote_queue=market.events.qsize(),
            signal_entries=len(stats._entries),
            retired_entries=len(stats._retired),
            unfilled_details=len(stats._unfilled_recent),
            archived_details=len(stats._archived_unfilled),
            timing_rows=len(stats.timings._rows),
            timing_skips=len(stats.timings._skips),
            tracked_orders=len(trade.tracked),
            positions=len(trade.positions),
            order_queries=len(trade.client._order_queries)))
    def producer():
        count=0
        try:
            while not stop.is_set():
                if count%32==0:
                    stop.wait(max(0.,start+count/rate-time.perf_counter()))
                    if time.perf_counter()-start>=seconds:
                        break
                symbol=market.symbols[count%len(market.symbols)]
                value=(1.01 if count%len(market.symbols)<8 else 1.03)+(count//len(market.symbols)%2)*.0001
                row=json.loads(json.dumps(dict(s=symbol,p=str(value),b=str(value),B='2',u=count+2,
                    T=int(case.case.now*1000))))
                if count%3==0:
                    market.update(row['s'],row['p'],row['T'])
                elif count%3==1:
                    market.update_book(row['s'],row['b'],row['B'],row['T'],row['u'])
                else:
                    market.update_direct_book(row['s'],row['b'],row['B'],row['T'],row['u'])
                count+=1
        except Exception as exc:
            errors.append(repr(exc))
        finally:
            stop.set()
    thread=threading.Thread(target=producer,name='offline-three-feeds')
    def publish_mirror():
        try:
            while not stop.is_set():
                began=time.perf_counter()
                market.write_mirror()
                mirror_samples.append((time.perf_counter()-began)*1000)
                stop.wait(max(.02, cfg.WS_MIRROR_SECONDS))
        except Exception as exc:
            errors.append(repr(exc))
            stop.set()
    mirror_thread=threading.Thread(target=publish_mirror,name='offline-price-mirror') if mirror else None
    previous={key:sum(feed.counts.get(key,0) for feed in market.quote_feeds)
              for key in ('received','decided','overflow','rejected_backlog')}
    with hot.production_gil():
        if mirror_thread is not None:
            mirror_thread.start()
        thread.start()
        maintenance,feedback,report,memory_at=start,start,start+min(30.,seconds),start
        try:
            while not stop.is_set() or not market.events.empty():
                now=time.perf_counter()
                if now>=maintenance:
                    for i in range(64):
                        stats.timings.skipped(f'UNRELATED{i}USDT',dict(order_bar_open_ms=case.case.bar),
                            'dual-test',str(int((now-start)*4)%2))
                    if now>=feedback:
                        trade._dual_last_feedback=0.
                        feedback=now+3.
                    began=time.perf_counter()
                    trade.step(now=case.case.now)
                    samples.append((time.perf_counter()-began)*1000)
                    maintenance=time.perf_counter()+.25
                try:
                    event=market.events.get(timeout=.001)
                except queue.Empty:
                    event=None
                else:
                    if event is not None:
                        market.decide(event,trade.on_tick)
                    market.events.task_done()
                if now>=report:
                    values=sorted(samples)
                    row=dict(version=label,through_seconds=round(now-start,1),maintenance_steps=len(values),
                        maintenance_p50_ms=round(statistics.median(values),3),
                        maintenance_p95_ms=round(values[int((len(values)-1)*.95)],3),
                        maintenance_max_ms=round(max(values),3),queue=market.events.qsize())
                    windows.append(row)
                    print(json.dumps(row),flush=True)
                    samples=[]
                    report=now+min(30.,seconds)
                if now>=memory_at:
                    memory_sample(now-start)
                    memory_at=now+10.
                if trace_tail > 0 and trace_start is None and now-start >= seconds-trace_tail:
                    gc.collect()
                    tracemalloc.start()
                    trace_before=tracemalloc.take_snapshot()
                    trace_start=now
            counts={key:sum(feed.counts.get(key,0) for feed in market.quote_feeds)-previous[key] for key in previous}
            if not memory_samples or memory_samples[-1]['through_seconds'] < time.perf_counter()-start-1.:
                memory_sample(time.perf_counter()-start)
            if trace_before is not None:
                gc.collect()
                trace_diff=[str(row) for row in tracemalloc.take_snapshot().compare_to(trace_before,'lineno')[:15]]
                tracemalloc.stop()
            if samples:
                values=sorted(samples)
                row=dict(version=label,through_seconds=round(time.perf_counter()-start,1),
                    maintenance_steps=len(values),maintenance_p50_ms=round(statistics.median(values),3),
                    maintenance_p95_ms=round(values[int((len(values)-1)*.95)],3),
                    maintenance_max_ms=round(max(values),3),queue=market.events.qsize())
                windows.append(row)
                print(json.dumps(row),flush=True)
            assert not errors,errors
            assert len(trade.tracked)==16 and len(case.batches)==8
            return dict(windows=windows,memory_samples=memory_samples,trace_tail_seconds=trace_tail,
                trace_retained_diff=trace_diff,counters=counts,queue_peak=market.events.peak,
                final_queue=market.events.qsize(),latency_cache_entries=len(stats.timings._rows),
                skips_retained=len(stats.timings._skips),
                mirror_writes=len(mirror_samples),
                mirror_p50_ms=round(statistics.median(mirror_samples),3) if mirror_samples else None,
                mirror_p99_ms=round(sorted(mirror_samples)[int((len(mirror_samples)-1)*.99)],3) if mirror_samples else None)
        finally:
            stop.set()
            thread.join(5.)
            if mirror_thread is not None:
                mirror_thread.join(5.)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline',default='06cebee')
    parser.add_argument('--seconds',type=float,default=120.)
    parser.add_argument('--rate',type=int,default=8000)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--memory',action='store_true',help='measure retained pre-order evidence instead of sustained traffic')
    parser.add_argument('--mirror',action='store_true',help='also run the production mirror writer at its configured interval')
    parser.add_argument('--trace-tail',type=float,default=0.,help='trace retained Python allocations only for the final N seconds')
    parser.add_argument('--versions',nargs='+',choices=('before','after'),default=['before','after'])
    args=parser.parse_args()
    if not 1<=args.seconds<=600 or args.rate<1 or args.trace_tail<0 or args.trace_tail>args.seconds:
        parser.error('seconds 1..600, positive rate, and trace-tail between zero and seconds required')
    old_timing=baseline_module('v9711_live.execution._old_display_timing','v9711_live/execution/entry_timing.py',args.baseline)
    with patch.object(session_entries,'EntryTimings',old_timing.EntryTimings):
        old_stats=baseline_module('v9711_live.execution._old_display_stats','v9711_live/execution/session_entries.py',args.baseline)
    old_trade=baseline_module('v9711_live.execution._old_display_trade','v9711_live/execution/dual_trade.py',args.baseline)
    old_market=baseline_module('v9711_live.execution._old_display_market','v9711_live/execution/ws_market.py',args.baseline)
    logging.disable(logging.CRITICAL)
    results=[]
    if args.memory:
        for label,market_module,timing_class,compact in (
            ('before',old_market,old_timing.EntryTimings,False),('after',ws_market,EntryTimings,True)):
            if label not in args.versions:
                continue
            result=dict(version=label,**memory_case(market_module,timing_class,compact))
            results.append(result)
            print(json.dumps(result),flush=True)
        args.output.parent.mkdir(parents=True,exist_ok=True)
        args.output.write_text(json.dumps(dict(rows=results,scope='tracemalloc for 512 pre-order evidence records; '
            'not whole-process RSS or proof of the production stall cause'),indent=2)+'\n',encoding='utf-8')
        return
    for label,trade_class,market_class,stats_class in (
        ('before',old_trade.DualTrade,old_market.DualMarket,old_stats.SessionEntryStats),
        ('after',dual_trade.DualTrade,ws_market.DualMarket,session_entries.SessionEntryStats)):
        if label not in args.versions:
            continue
        gc.collect()
        def capture(case,market,*unused):
            return run_case(case,market,seconds=args.seconds,rate=args.rate,label=label,
                mirror=args.mirror,trace_tail=args.trace_tail)
        with patch.object(hot,'feedback_case',capture),patch.object(runner,'SessionEntryStats',stats_class):
            result=hot.owner_case(trade_class,market_class,1,'feedback')
        results.append(dict(version=label,**result))
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(dict(seconds=args.seconds,rate=args.rate,rows=results,
        scope=__doc__),indent=2)+'\n',encoding='utf-8')


if __name__=='__main__':
    main()
