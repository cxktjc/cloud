"""Offline mailbox cost/bounds only; not a WS throughput or latency acceptance."""
import argparse
import gc
import json
from pathlib import Path
import statistics
import sys
import time
import tracemalloc

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from v9711_live import config as cfg
from v9711_live.execution.entry_opportunities import EntryOpportunities
from v9711_live.execution.ws_market import Tick


def templates(bar, count):
    return {f'N{i}USDT': {leg: dict(strategy_leg=leg, plan_key=f'{i}:{bar}:{leg}',
        order_bar_open_ms=bar, limit_price=price, exit_due_epoch=(bar+2*cfg.BAR_MS)/1000)
        for leg, price in (('NEW', 1.), ('BASE', .995))} for i in range(count)}


def tick(symbol, price, bar, source='tick', seq=1):
    return Tick(symbol, str(price), bar+1000, time.monotonic_ns(), 1, 1, source, True,
                received_epoch_ms=bar+1000, receive_seq=seq, price_value=price)


def run(iterations=100000, repeats=3, symbols=256, bars=15):
    bar = int(time.time()*1000)//cfg.BAR_MS*cfg.BAR_MS
    box = EntryOpportunities()
    box.publish(templates(bar, 1), 'benchmark', True)
    far, near = tick('N0USDT', 1.3, bar), tick('N0USDT', 1.018, bar)
    def capture(frame):
        return box.enabled and box.offer(frame, 1)
    costs = {}
    for name, frame, enabled in (('disabled', far, False), ('far', far, True),
                                  ('duplicate_near', near, True), ('settled', near, True)):
        box.enabled = enabled
        if name == 'settled':
            box.settle_plan(next(iter(box.policies['N0USDT'].keys)))
        for _ in range(1000):
            capture(frame)
        cpu, wall = [], []
        for _ in range(repeats):
            t0, c0 = time.perf_counter(), time.process_time()
            for _ in range(iterations):
                capture(frame)
            cpu.append((time.process_time()-c0)*1e6/iterations)
            wall.append((time.perf_counter()-t0)*1e6/iterations)
        costs[name] = dict(cpu_us_median=round(statistics.median(cpu), 3),
                           wall_us_median=round(statistics.median(wall), 3))

    box = EntryOpportunities()
    snapshots = []
    tracemalloc.start()
    for n in range(bars):
        current = bar+n*cfg.BAR_MS
        box.publish(templates(current, symbols), 'bounded-memory', True)
        for symbol in box.policies:
            for source in ('tick', 'bid0', 'bookTicker'):
                for seq, price in enumerate((1.018, .999, .99), 1):
                    box.offer(tick(symbol, price, current, source, seq), 1)
            for retry in range(12):
                box.defer_symbol(symbol, current/1000+retry)
        assert len(box._records) <= symbols
        proofs = sum(len(r['proofs']) for r in box._records.values())
        assert proofs <= 12*symbols
        assert len(box._heap) <= 2*symbols+32
        if (n+1) % max(1, bars//3) == 0:
            gc.collect()
            retained, peak = tracemalloc.get_traced_memory()
            snapshots.append(dict(bar=n+1, records=len(box._records), proofs=proofs,
                heap=len(box._heap), retained_bytes=retained, peak_bytes=peak))
    tracemalloc.stop()
    return dict(iterations=iterations, repeats=repeats, mailbox_only=costs,
                memory_symbols=symbols, memory_bars=bars, memory=snapshots,
                note='Parsed Tick mailbox only; excludes decode, sockets, owner, disk, RSS and actual orders.')


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--iterations', type=int, default=100000)
    p.add_argument('--repeats', type=int, default=3)
    p.add_argument('--symbols', type=int, default=256)
    p.add_argument('--bars', type=int, default=15)
    p.add_argument('--output', type=Path)
    args = p.parse_args()
    result = run(args.iterations, args.repeats, args.symbols, args.bars)
    encoded = json.dumps(result, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded+'\n', encoding='utf-8')
    print(encoded)
