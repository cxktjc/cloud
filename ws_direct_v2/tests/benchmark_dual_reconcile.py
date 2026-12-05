"""Offline repeated exact ACK reconciliation with eight groups and retained history.

Real dual owner and incremental journal, temporary files, simulated exact account
replies. No live subscriptions/orders; this does not measure network fill rates.
"""
import argparse
import gc
import json
import logging
from pathlib import Path
import statistics
import time
from unittest.mock import patch

from tests import test_dual_trade as fixture
from tests.benchmark_dual_hotpath import production_gil
from tests.benchmark_ws_diagnostics import baseline_module
from v9711_live.execution import dual_trade


def measure(trade_class, steps, history):
    with patch.object(fixture, 'DualTrade', trade_class):
        case = fixture.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        case.setUp()
    try:
        trade = case.trade
        with patch('time.time', lambda: case.case.now), production_gil():
            case.publish(tuple(f'N{i}USDT' for i in range(8)))
            for i in range(8):
                case.event(f'N{i}USDT')
            trade.ledger.state['dual_entry_outcomes'].update({str(i): dict(
                cid=f'old_{i}', status='CANCELED', executed_qty=0., signal_follow=False,
                retry=False, retry_after=case.case.now-100) for i in range(history)})
            trade.ledger.enable_background(incremental=True)
            trade._dual_last_feedback = case.case.now
            trade.step(now=case.case.now)
            trade.ledger.flush()
            before = json.dumps(trade.ledger.state, sort_keys=True)
            gates = saves = queries = 0
            gate, save, query = trade._publish_entry_gate, trade.ledger.save, trade.client.query_exact_order
            def publish():
                nonlocal gates
                gates += 1
                return gate()
            def request_save():
                nonlocal saves
                saves += 1
                return save()
            def exact(*args, **kwargs):
                nonlocal queries
                queries += 1
                return query(*args, **kwargs)
            samples = []
            with patch.object(trade, '_publish_entry_gate', publish), \
                 patch.object(trade.ledger, 'save', request_save), \
                 patch.object(trade.client, 'query_exact_order', exact):
                for _ in range(steps):
                    began = time.perf_counter_ns()
                    trade.step(now=case.case.now)
                    samples.append((time.perf_counter_ns()-began)/1e6)
            assert json.dumps(trade.ledger.state, sort_keys=True) == before
            assert len(trade.tracked) == 16 and len(case.batches) == 8 and not trade.positions
            assert queries == steps*16
            return dict(steps=steps, groups=8, exact_queries=queries, history=history,
                median_ms=round(statistics.median(samples), 3),
                p95_ms=round(sorted(samples)[int((len(samples)-1)*.95)], 3),
                max_ms=round(max(samples), 3), gate_publications=gates, save_requests=saves,
                state_unchanged=True)
    finally:
        case.doCleanups()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', default='0457244')
    parser.add_argument('--steps', type=int, default=120)
    parser.add_argument('--history', type=int, default=8192)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if min(args.steps, args.repeats) < 1 or not 0 <= args.history <= 8192:
        parser.error('positive counts and history within retained limit 0..8192 required')
    old = baseline_module('v9711_live.execution._baseline_ack_replay',
        'v9711_live/execution/dual_trade.py', args.baseline)
    logging.disable(logging.CRITICAL)
    results = []
    for iteration in range(args.repeats):
        versions = [('before', old.DualTrade), ('after', dual_trade.DualTrade)]
        if iteration % 2:
            versions.reverse()
        for version, cls in versions:
            gc.collect()
            result = dict(version=version, iteration=iteration+1,
                **measure(cls, args.steps, args.history))
            results.append(result)
            print(json.dumps(result), flush=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(dict(baseline=args.baseline, rows=results,
        scope='Offline owner maintenance with stable zero-fill NEW replies; '
              'all 16 exact queries retained every step, real temporary incremental journal; '
              'no TLS, live orders, network or production fill-rate claim.'), indent=2)+'\n', encoding='utf-8')


if __name__ == '__main__':
    main()
