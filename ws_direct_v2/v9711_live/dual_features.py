"""Past-bar dual features and monthly walk-forward thresholds.

The historical touch-pool warmup is prepared locally. Remote signal reads one
small JSON manifest and its existing rolling completed bars; it never scans
months of MySQL history to reconstruct a percentile at startup.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import math
from pathlib import Path

from . import config as cfg
from .local_poll import CachedJsonFile

MODEL = 'dual_final_qv08_qv20_v1'
MIN_TRAIN_MONTHS = 3
WINDOW = 20
MIN_PERIODS = 10
DVOL_CAP = .015


def month_start_ms(month):
    if not isinstance(month, str) or len(month) != 6 or not month.isdigit():
        raise ValueError('month must be YYYYMM')
    return int(datetime(int(month[:4]), int(month[4:]), 1, tzinfo=timezone.utc).timestamp()*1000)


def next_month(month):
    year, number = int(month[:4]), int(month[4:])
    return f'{year + (number == 12):04d}{number % 12 + 1:02d}'


def month_sequence(start, end):
    month_start_ms(start)
    month_start_ms(end)
    if start > end:
        raise ValueError('training start is after its end')
    result = []
    while start <= end:
        result.append(start)
        start = next_month(start)
    return result


@dataclass(frozen=True)
class DualThreshold:
    month: str
    base: float
    new: float
    trained_through: str
    train_months: int


class DualWarmup:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.reader = CachedJsonFile(self.path)
        self.error = ''

    def for_bar(self, bar_ms):
        """Missing, stale-month or future-contaminated warmup never falls back."""
        self.error = ''
        try:
            month = datetime.fromtimestamp(bar_ms / 1000, timezone.utc).strftime('%Y%m')
            data = self.reader.read()
            if not isinstance(data, dict) or data.get('model') != MODEL or data.get('schema_version') != 1:
                raise ValueError('dual warmup manifest missing or incompatible')
            row = data['months'][month]
            training = row['training_months']
            if (not isinstance(training, list) or len(training) < MIN_TRAIN_MONTHS
                    or training != month_sequence(training[0], training[-1])
                    or next_month(training[-1]) != month):
                raise ValueError('warmup needs contiguous prior months, ending before target month')
            if int(row['training_end_exclusive_ms']) != month_start_ms(month):
                raise ValueError('warmup training cutoff does not match target month')
            if row.get('pool_price_reference') != 'bar_open':
                raise ValueError('unrecognized historical touch-pool reference')
            if row.get('new_quantile') != .08 or row.get('base_quantile') != .20:
                raise ValueError('warmup must use NEW q08 and BASE q20 historical touch pools')
            base, new = float(row['base_threshold']), float(row['new_threshold'])
            if not all(math.isfinite(x) and x > 0 for x in (base, new)):
                raise ValueError('non-positive/non-finite warmup threshold')
            return DualThreshold(month, base, new, training[-1], len(training))
        except (KeyError, ValueError, TypeError, IndexError, OverflowError) as exc:
            self.error = str(exc)
            return None


def completed_features(bars, symbols, target_ms):
    """20 exact calendar cells before target; per-symbol missing cells are zero.

    Returns None on a missing whole-market bar. Incomplete target/future bars
    cannot affect either feature. The existing 96-bar remote window suffices.
    """
    if target_ms % cfg.BAR_MS:
        raise ValueError('feature target must be an aligned 3m bar')
    symbols = tuple(sorted(set(symbols)))
    rows = {s: {int(b.open_time_ms): b for b in bars.get(s, ())
                if target_ms-WINDOW*cfg.BAR_MS <= int(b.open_time_ms) < target_ms}
            for s in symbols}
    times = set().union(*(set(r) for r in rows.values())) if rows else set()
    calendar = tuple(range(target_ms-WINDOW*cfg.BAR_MS, target_ms, cfg.BAR_MS))
    if not all(t in times for t in calendar):
        return None
    result = {}
    for symbol, series in rows.items():
        volumes, down = [], []
        for t in calendar:
            bar = series.get(t)
            qv = float(bar.quote_volume) if bar else 0.
            volumes.append(qv if math.isfinite(qv) else 0.)
            if bar and math.isfinite(bar.open) and math.isfinite(bar.low):
                value = (bar.open-bar.low)/max(bar.open, 1e-12)
            else:
                value = 0.
            down.append(value if math.isfinite(value) else 0.)
        result[symbol] = dict(qv20=math.fsum(volumes)/WINDOW, dvol20=math.fsum(down)/WINDOW)
    return result
