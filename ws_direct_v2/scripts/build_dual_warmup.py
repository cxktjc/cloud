"""Export prior-month dual touch-pool thresholds locally; no remote DB warmup.

Uses the reference's existing audited .npy monthly pools, with no market-data
queries, strategy runs or production writes. Run again before a new month with
that month's complete historical pools. An incomplete current month is refused.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

from v9711_live.contracts import atomic_write_json
from v9711_live.dual_features import MODEL, month_sequence, month_start_ms, next_month


def export(pool_dir, *, start, through, coverage_end_ms, now_ms=None):
    # numpy is a LOCAL export dependency only, absent from live requirements.
    import numpy as np
    now_ms = int(datetime.now(timezone.utc).timestamp()*1000) if now_ms is None else now_ms
    if month_start_ms(next_month(through)) > now_ms:
        raise ValueError('through-month is incomplete; future/current-month pools cannot warm up live thresholds')
    if int(coverage_end_ms) < month_start_ms(next_month(through)):
        raise ValueError('pool source coverage is incomplete; rebuild monthly pools from complete data first')
    months = month_sequence(start, through)
    if len(months) < 3:
        raise ValueError('at least three complete training months are required')
    pools = {'base': [], 'new': []}
    provenance = {}
    for month in months:
        for leg in pools:
            path = Path(pool_dir) / f'{month}_{leg}.npy'
            raw = np.load(path, allow_pickle=False)
            if raw.ndim != 1 or not np.isfinite(raw).all() or (raw <= 0).any():
                raise ValueError(f'invalid positive finite 1d touch pool: {path}')
            pools[leg].append(raw)
            provenance[path.name] = dict(count=len(raw), sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    target = next_month(through)
    row = dict(training_months=months, training_end_exclusive_ms=month_start_ms(target),
        pool_price_reference='bar_open', new_quantile=.08, base_quantile=.20,
        base_threshold=float(np.quantile(np.concatenate(pools['base']), .20)),
        new_threshold=float(np.quantile(np.concatenate(pools['new']), .08)),
        sample_counts={leg: sum(len(a) for a in arrays) for leg, arrays in pools.items()},
        source_files=provenance, source_data_end_exclusive_ms=int(coverage_end_ms))
    return dict(schema_version=1, model=MODEL, generated_at_epoch_ms=now_ms,
                months={target: row})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pool-dir', type=Path, required=True,
                        help='Local dual_final reference pool_cache directory; never a remote MySQL history scan.')
    parser.add_argument('--start-month', default='202506')
    parser.add_argument('--through-month', required=True, help='Last complete training month, YYYYMM.')
    parser.add_argument('--pool-registration', type=Path, required=True,
                        help='Reference pool-build registration JSON with end_exclusive_utc; rejects old partial-month caches.')
    parser.add_argument('--out', type=Path, default=Path('config/dual_warmup.json'))
    args = parser.parse_args()
    registration = json.loads(args.pool_registration.read_text(encoding='utf-8-sig'))
    end = datetime.fromisoformat(registration['end_exclusive_utc'].replace('Z', '+00:00'))
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    payload = export(args.pool_dir, start=args.start_month, through=args.through_month,
                     coverage_end_ms=int(end.timestamp()*1000))
    atomic_write_json(args.out, payload)
    month, row = next(iter(payload['months'].items()))
    print(f'{args.out}: month={month} training_months={len(row["training_months"])} '
          f'NEW_q08={row["new_threshold"]:.12g} BASE_q20={row["base_threshold"]:.12g}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
