"""Offline capacity CPU audit, real three-feed owner and temporary exact ledger.

No sockets, exchange I/O or live account data. Latencies are local serial turns,
not a throughput/network acceptance. Run separate processes for each revision.
"""
import argparse
from contextlib import contextmanager
import cProfile
import json
import logging
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


@contextmanager
def revision_modules(revision):
    if not revision:
        yield
        return
    import v9711_live.execution as package
    parent = ROOT/'var/validation_v2'
    parent.mkdir(parents=True, exist_ok=True)
    leaves = ('base_extra', 'new_signal_exit', 'dual_trade', 'dual_book', 'dual_rotation',
              'dual_diagnostics', 'dual_follow', 'dual_expiry', 'entry_opportunities',
              'ws_market', 'ws_direct', 'dual_gate')
    with tempfile.TemporaryDirectory(prefix='capacity_hotpath_', dir=parent) as temp:
        folder = Path(temp)
        for leaf in leaves:
            result = subprocess.run(['git', '-c', 'safe.directory='+ROOT.parent.as_posix(), 'show',
                f'{revision}:ws_direct_v2/v9711_live/execution/{leaf}.py'],
                cwd=ROOT, check=True, capture_output=True)
            (folder/(leaf+'.py')).write_bytes(result.stdout)
        package.__path__.insert(0, str(folder))
        try:
            yield
        finally:
            package.__path__.remove(str(folder))


def measure(scenario, symbols, frames, profile_path):
    from tests.test_base_extra import BaseExtraTests
    from v9711_live import config as cfg
    from v9711_live.execution.ws_market import DualMarket
    h = BaseExtraTests('test_full_trade_with_empty_signal_places_base_only_without_waiting_for_signal_fill')
    h.setUp()
    try:
        trade, fixture = h.trade, h.f
        fixture.case.stack.enter_context(patch('time.time', lambda: fixture.case.now))
        names = tuple(f'N{i}USDT' for i in range(symbols))
        cfg.SYMBOLS_FILE.write_text('\n'.join(names))
        metadata = {'symbols': {s: dict(tick='.001', step='1', min_qty='1', min_notional='5') for s in names}}
        trade.client.publish_metadata_snapshot(metadata, 'offline-capacity-hotpath')
        market = trade.market = DualMarket(names, fixture.case.root/'unused-prices.json',
            book_source='relay', relay_options=dict(host='127.0.0.1', port=0,
                secret=b'offline-capacity-hotpath-secret!!', shards=2))
        market.events.enable_ingress_screening()
        for feed in market.quote_feeds:
            for group in feed.generation:
                feed.group_connected(group)
        while not market.events.empty():
            market.events.get_nowait()
            market.events.task_done()
        h.h.publish([], names)
        trade._desired_reader = SimpleNamespace(read=lambda: fixture.payload,
            revision=trade._dual_last_signal_revision+1, last_read_status='ok')
        trade._load_dual_signal(fixture.case.now)
        stamp = int(fixture.case.now*1000)
        # Prime quotes outside admission range without using the owner; the
        # measured loop still includes actual ingress, queue and owner work.
        for symbol in names:
            for source in range(3):
                ingest(market, source, symbol, '1.03', stamp, 1)
                drain(market, lambda _: None)
        if scenario != 'full_idle':
            for symbol in ('N2USDT', 'N3USDT'):
                fixture.event(symbol, 1.01)
            assert len(h.extra()) == 2
            if scenario in ('extra_full', 'exhausted_pool'):
                for cid in tuple(h.extra()):
                    h.fill_extra(cid)
        assert len(trade.positions) == (6 if scenario in ('extra_full', 'exhausted_pool') else 4)
        trade._dual_last_feedback = fixture.case.now
        trade._publish_entry_gate()
        initial_orders, initial_positions = set(trade.tracked), set(trade.positions)
        tracked = ('_publish_entry_gate', '_base_extra_plans', '_dual_admission_ceiling')
        counts = {name: 0 for name in tracked}
        originals = {name: getattr(trade, name) for name in tracked}
        for name, original in originals.items():
            def counted(*args, name=name, original=original, **kwargs):
                counts[name] += 1
                return original(*args, **kwargs)
            setattr(trade, name, counted)
        before_received = sum(f.counts.get('received', 0) for f in market.quote_feeds)
        before_decided = sum(f.counts.get('decided', 0) for f in market.quote_feeds)
        samples = []
        profile = cProfile.Profile() if profile_path else None
        if profile:
            profile.enable()
        wall, cpu = time.perf_counter(), time.process_time()
        for i in range(frames):
            index = (4+i%(symbols-4) if scenario == 'exhausted_pool' else i%(2 if scenario == 'full_idle' else 4))
            symbol = names[index]
            began = time.perf_counter_ns()
            ingest(market, i%3, symbol, str(1.01+(i//symbols%2)*.0001), stamp, i+2)
            drain(market, trade.on_tick)
            samples.append((time.perf_counter_ns()-began)/1e6)
        wall, cpu = time.perf_counter()-wall, time.process_time()-cpu
        if profile:
            profile.disable()
            profile.dump_stats(str(profile_path))
        assert set(trade.tracked) == initial_orders and set(trade.positions) == initial_positions
        assert not market.events.qsize()
        assert sum(f.counts.get('received', 0) for f in market.quote_feeds)-before_received == frames, (
            scenario, before_received, [dict(f.counts) for f in market.quote_feeds])
        samples.sort()
        return dict(case=scenario, frames=frames, symbols=symbols, position_legs=len(trade.positions),
            pending_legs=len(trade.tracked), cpu_ms=round(cpu*1000, 3), wall_ms=round(wall*1000, 3),
            frames_per_second=round(frames/wall), p50_ms=round(statistics.median(samples), 4),
            p99_ms=round(samples[int((frames-1)*.99)], 4), max_ms=round(max(samples), 4),
            calls=counts, queue_peak=market.events.peak, received=frames,
            owner_decisions=sum(f.counts.get('decided', 0) for f in market.quote_feeds)-before_decided,
            overflow=sum(f.counts.get('overflow', 0) for f in market.quote_feeds))
    finally:
        h.doCleanups()


def ingest(market, source, symbol, value, stamp, seq):
    if source == 0:
        market.update(symbol, value, stamp)
    elif source == 1:
        market.update_book(symbol, value, '2', stamp, seq)
    else:
        market.update_direct_book(symbol, value, '2', stamp, seq)


def drain(market, callback):
    while not market.events.empty():
        event = market.events.get_nowait()
        if event is not None:
            market.decide(event, callback)
        market.events.task_done()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--revision')
    parser.add_argument('--symbols', type=int, default=776)
    parser.add_argument('--frames', type=int, default=6000)
    parser.add_argument('--cases', nargs='+', default=['full_idle', 'extra_resting', 'extra_full', 'exhausted_pool'],
                        choices=('full_idle', 'extra_resting', 'extra_full', 'exhausted_pool'))
    parser.add_argument('--profile-dir', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.symbols < 6 or args.frames < 1:
        parser.error('symbols >= 6 and positive frames required')
    logging.disable(logging.CRITICAL)
    if args.profile_dir:
        args.profile_dir.mkdir(parents=True, exist_ok=True)
    with revision_modules(args.revision):
        rows = [measure(case, args.symbols, args.frames,
                        args.profile_dir/(case+'.prof') if args.profile_dir else None) for case in args.cases]
    result = dict(revision=args.revision or 'working-tree', rows=rows, no_live_network=True, scope=__doc__)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2)+'\n', encoding='utf-8')
    print(json.dumps(result))
