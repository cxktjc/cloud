"""Small offline CPU/retention check, not market-throughput acceptance."""
import gc
import json
from pathlib import Path
import statistics
import subprocess
import sys
import time
import tracemalloc
import types

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from v9711_live.execution.entry_timing import EntryTimings


def populate(timings, count, plans):
    for i in range(count):
        timings.register('XUSDT', str(i), dict(order_bar_open_ms=180000+(i % plans)*180000,
            strategy_leg='BASE', limit_price=1., _entry_timing_context=dict(
                _received_ns=100, received_epoch_ms=1.,
                source_clocks_at_registration={s: dict(receive_age_ms=1., source_age_ms=2., reason='available')
                                               for s in ('tick', 'relay', 'bookTicker')})), session_id='s')
        timings.mark_at(str(i), 'registered', 200, 2.)
        timings.mark_at(str(i), 'send', 300, 3.)
        timings.outcome(str(i), status='CANCELED', order_id=str(i+1), executed_qty=0.)


def cpu_case(factory, count, plans):
    elapsed = []
    for _ in range(3):
        timings = factory()
        populate(timings, count, plans)
        started = time.perf_counter_ns()
        timings.prune_before_bar((plans+2)*180000)
        elapsed.append((time.perf_counter_ns()-started)/1e6)
    return dict(rows=count, plans=plans, cleanup_median_ms=round(statistics.median(elapsed), 3),
                cleanup_max_ms=round(max(elapsed), 3))


def memory_case():
    timings = EntryTimings()
    tracemalloc.start()
    sizes = []
    for cycle in range(3):
        for i in range(1200):
            bar = (cycle*1200+i+1)*180000
            cid = str(bar)
            timings.register('XUSDT', cid, dict(order_bar_open_ms=bar, strategy_leg='BASE', limit_price=1.), session_id='s')
            timings.mark_at(cid, 'send', 100, 1.)
            timings.outcome(cid, status='CANCELED', order_id=cid, executed_qty=0.)
            timings.prune_before_bar(bar+180000)
        gc.collect()
        sizes.append(dict(plans=len(timings._evidence.plans), index=len(timings._evidence.index),
                          live_rows=len(timings._rows), traced_bytes=tracemalloc.get_traced_memory()[0]))
    tracemalloc.stop()
    assert all(s['plans'] == 1024 and s['index'] == 1024 and s['live_rows'] == 0 for s in sizes)
    return sizes


if __name__ == '__main__':
    source = subprocess.check_output(['git', '-c', f'safe.directory={ROOT.parent.as_posix()}',
        'show', 'c2b583c:ws_direct_v2/v9711_live/execution/entry_timing.py'], cwd=ROOT, text=True, encoding='utf-8')
    baseline = types.ModuleType('_entry_timing_baseline')
    exec(compile(source, '<c2b583c entry_timing>', 'exec'), baseline.__dict__)
    rows = []
    for count, plans in ((32, 16), (256, 32), (2048, 64), (2048, 2048)):
        for label, factory in (('before', baseline.EntryTimings), ('after', EntryTimings)):
            rows.append(dict(version=label, **cpu_case(factory, count, plans)))
    result = dict(scope='offline diagnostic cleanup only; no network or live latency guarantee',
                  cpu=rows, bounded_retention_cycles=memory_case())
    target = ROOT/'var/validation_v2/entry_evidence_v38.json'
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(result, indent=2)+'\n', encoding='utf-8')
    print(json.dumps(result, indent=2))
