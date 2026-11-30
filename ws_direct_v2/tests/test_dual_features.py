"""Local-only historical warmup, exact calendar features and no future input."""
from dataclasses import replace
from pathlib import Path
import tempfile
import unittest

from scripts.build_dual_warmup import export
from v9711_live.contracts import atomic_write_json
from v9711_live.dual_features import (DualWarmup, completed_features, month_start_ms)
from v9711_live.market_data import Bar


class DualFeatureTests(unittest.TestCase):
    def setUp(self):
        self.target = 100 * 180000
        self.rows = [Bar(t, 100., 101., 99., 100., float(i+1))
                     for i, t in enumerate(range(self.target-20*180000, self.target, 180000))]

    def test_features_match_pandas_reference_and_ignore_future_rows(self):
        import numpy as np
        import pandas as pd
        rows = self.rows + [Bar(self.target, 1., 1., 0., 1., 1e12)]
        result = completed_features({'X': rows}, ['X'], self.target)['X']
        q = pd.Series([b.quote_volume for b in rows]).rolling(20, min_periods=10).mean().shift(1).iloc[-1]
        dv = pd.Series([(b.open-b.low)/b.open for b in rows]).rolling(20, min_periods=10).mean().shift(1).iloc[-1]
        np.testing.assert_allclose([result['qv20'], result['dvol20']], [q, dv], rtol=1e-12)

    def test_individual_gaps_are_zero_but_whole_market_gap_blocks(self):
        sparse = self.rows[1:]
        rows = {'X': sparse, 'Y': self.rows}
        self.assertAlmostEqual(completed_features(rows, rows, self.target)['X']['qv20'], 10.45)
        self.assertIsNone(completed_features({'X': sparse}, ['X'], self.target))

    def test_invalid_volumes_zero_fill_and_no_target_bar_in_features(self):
        rows = [replace(b, quote_volume=float('nan')) for b in self.rows]
        self.assertEqual(completed_features({'X': rows}, ['X'], self.target)['X']['qv20'], 0.)

    def test_export_and_runtime_use_only_completed_prior_month_pools(self):
        import numpy as np
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for month in ('202606', '202607', '202608'):
                for leg in ('base', 'new'):
                    np.save(root/f'{month}_{leg}.npy', np.arange(1., 11.))
            payload = export(root, start='202606', through='202608', coverage_end_ms=month_start_ms('202609'), now_ms=month_start_ms('202609'))
            path = root/'warmup.json'
            atomic_write_json(path, payload)
            loader = DualWarmup(path)
            thresholds = loader.for_bar(month_start_ms('202609'))
            self.assertIsNotNone(thresholds, loader.error)
            self.assertAlmostEqual(thresholds.base, float(np.quantile(np.tile(np.arange(1., 11.), 3), .2)))
            self.assertIsNone(loader.for_bar(month_start_ms('202610')))
            with self.assertRaisesRegex(ValueError, 'incomplete'):
                export(root, start='202606', through='202608', coverage_end_ms=month_start_ms('202609'), now_ms=month_start_ms('202608'))
            with self.assertRaisesRegex(ValueError, 'source coverage is incomplete'):
                export(root, start='202606', through='202608', coverage_end_ms=month_start_ms('202608'), now_ms=month_start_ms('202610'))
            row = payload['months']['202609']
            row['training_months'] = ['202607', '202608', '202609']
            atomic_write_json(path, payload)
            self.assertIsNone(loader.for_bar(month_start_ms('202609')))

    def test_missing_warmup_has_no_static_threshold_fallback(self):
        with tempfile.TemporaryDirectory() as folder:
            loader = DualWarmup(Path(folder)/'missing')
            self.assertIsNone(loader.for_bar(month_start_ms('202611')))
            self.assertTrue(loader.error)
