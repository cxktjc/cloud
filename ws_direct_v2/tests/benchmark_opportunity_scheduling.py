"""Offline owner retry CPU / three-source proof validation, not wire-rate acceptance.

--revision loads ALL changed execution modules from that local Git revision
before fixture imports. No production sockets, accounts, services or real orders.
"""
import argparse
from contextlib import contextmanager
import json
import logging
from pathlib import Path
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
    parent = ROOT/'var'/'validation_v2'
    parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='opportunity_baseline_', dir=parent) as temp:
        folder = Path(temp).resolve()
        assert folder.is_relative_to(parent.resolve())
        leaves = ('entry_opportunities', 'ws_market', 'ws_direct', 'dual_trade',
                  'dual_book', 'dual_rotation', 'dual_diagnostics',
                  'entry_timing', 'cancel_pacing', 'terminal')
        for leaf in leaves:
            result = subprocess.run(['git', '-c', 'safe.directory='+str(ROOT.parent).replace('\\', '/'),
                'show', f'{revision}:ws_direct_v2/v9711_live/execution/{leaf}.py'],
                cwd=ROOT, check=True, capture_output=True)
            (folder/(leaf+'.py')).write_bytes(result.stdout)
        package.__path__.insert(0, str(folder))
        try:
            yield
        finally:
            package.__path__.remove(str(folder))


def run(symbols, rounds):
    from tests import test_dual_trade as fixture
    from v9711_live import config as cfg
    from v9711_live.execution import dual_book
    from v9711_live.execution.ws_market import DualMarket
    h = fixture.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
    h.setUp()
    try:
        names = tuple(f'N{i}USDT' for i in range(symbols))
        cfg.SYMBOLS_FILE.write_text('\n'.join(names))
        metadata = {'symbols': {
            s: dict(tick='.001', step='1', min_qty='1', min_notional='5') for s in names}}
        cfg.EXCHANGE_INFO_CACHE_FILE.write_text(json.dumps(metadata))
        h.trade.client.publish_metadata_snapshot(metadata, 'offline-opportunity-cost')
        market = h.trade.market = DualMarket(names, h.case.root/'unused-prices.json',
            book_source='relay', relay_options=dict(host='127.0.0.1', port=0,
                secret=b'offline-opportunity-cpu-no-orders!!', shards=2))
        for feed in market.quote_feeds:
            for group in feed.generation:
                feed.group_connected(group)
        while not market.events.empty():
            market.events.get_nowait()
            market.events.task_done()
        h.trade._dual_subscription_sources = None
        h.publish(names)
        h.trade._desired_reader = SimpleNamespace(read=lambda: h.payload, revision=1, last_read_status='ok')
        h.trade._load_dual_signal(h.case.now)
        for i in range(8):
            h.event(f'N{i}USDT', 1.018)
        retiring_limit = getattr(dual_book, 'MAX_ROTATION_RETIRING_GROUPS', 1)
        first_waiter = 8+retiring_limit
        if symbols <= first_waiter:
            raise ValueError(f'at least {first_waiter+1} symbols required for this revision')
        for i in range(8, first_waiter):
            h.event(f'N{i}USDT', 1.01)
        assert len(h.trade.dual_book.rotation_backlog_groups()) == retiring_limit
        assert len(h.trade.dual_book.pending_groups()) == 8
        box = market.entry_opportunities
        stamp = int(h.case.now*1000)
        for symbol in names[first_waiter:]:
            market.update(symbol, '.99', stamp)
            market.update_book(symbol, '.99', '2', stamp, 1)
            market.update_direct_book(symbol, '.99', '2', stamp, 1)
        pending = box.pending_hint
        began, cpu = time.perf_counter(), time.process_time()
        before = box.claimed
        for _ in range(rounds):
            turns = 0
            while box.next_due() <= h.case.now:
                h.trade._service_entry_opportunities(limit=32, budget_seconds=.1)
                turns += 1
                assert turns <= symbols+1, 'ready timer spun without consuming work'
            h.case.now += .26
        blocked = dict(symbols=symbols, waiting_symbols=pending, retiring_group_limit=retiring_limit,
            physical_groups=len(h.trade.dual_book.physical_pending_groups()), simulated_seconds=round(rounds*.26, 3),
            cpu_ms=round((time.process_time()-cpu)*1000, 3),
            elapsed_ms=round((time.perf_counter()-began)*1000, 3), claims=box.claimed-before,
            retained=box.pending_hint)
        assert box.pending_hint == pending and len(h.batches) == first_waiter
        # Compare proof selection work with the SAME twelve stages/three frames.
        box.pause(0.)
        claim = box.claim(h.case.now)
        validations = 0
        original = market.opportunity_evidence_valid
        def validate(evidence):
            nonlocal validations
            validations += 1
            return original(evidence)
        samples = 2000
        began, cpu = time.perf_counter(), time.process_time()
        with patch.object(market, 'opportunity_evidence_valid', side_effect=validate):
            for _ in range(samples):
                quote, _ = market.opportunity_quote(claim)
                assert quote['selected'] == .99
        proof = dict(samples=samples, validations_per_selection=validations/samples,
            cpu_us_per_selection=round((time.process_time()-cpu)*1e6/samples, 3),
            wall_us_per_selection=round((time.perf_counter()-began)*1e6/samples, 3))
        return dict(blocked_owner=blocked, three_feed_proof=proof,
            scope=__doc__, no_live_network=True)
    finally:
        h.doCleanups()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--revision')
    parser.add_argument('--symbols', type=int, default=256)
    parser.add_argument('--rounds', type=int, default=60)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.symbols < 10 or not 1 <= args.rounds <= 80:
        parser.error('symbols >= 10 and rounds in 1..80 (within fixture Signal TTL) required')
    logging.disable(logging.CRITICAL)
    with revision_modules(args.revision):
        result = dict(revision=args.revision or 'working-tree', **run(args.symbols, args.rounds))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2)+'\n', encoding='utf-8')
    print(json.dumps(result))
