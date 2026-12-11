"""Diagnostic scans yield at safe boundaries before the coherent owner snapshot."""
import unittest
from unittest.mock import patch

from tests import test_dual_trade as fixtures


class FeedbackPhasePriorityTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade, self.market = self.h.trade, self.h.trade.market

    def queue_crossing(self):
        self.market.update('N0USDT', '1.01', int(self.h.case.now*1000))

    def assert_sent_pair(self):
        self.assertEqual(len(self.h.batches), 1,
            'queued crossing waited for the next diagnostic scan')
        self.assertEqual(len(self.h.batches[0]), 2)

    def assert_coherent_feedback(self):
        shown = self.trade.view.render.call_args.kwargs
        self.assertEqual(len(shown['open_orders']), 2)
        self.assertEqual(shown['pending_group_count'], 1)
        self.assertEqual(len(shown['entry_diagnostics']['selected_to_place']), 2)

    def test_presentation_crossing_runs_before_connection_metrics(self):
        presentation, metrics = self.market.presentation_prices, self.market.metrics
        def present(**kwargs):
            result = presentation(**kwargs)
            self.queue_crossing()
            return result
        def measure(**kwargs):
            self.assert_sent_pair()
            return metrics(**kwargs)
        with patch.object(self.market, 'presentation_prices', side_effect=present), \
             patch.object(self.market, 'metrics', side_effect=measure):
            self.trade.step(now=self.h.case.now)
        self.assert_coherent_feedback()

    def test_metrics_crossing_runs_before_history_percentiles(self):
        metrics, summary = self.market.metrics, self.trade.session_entries.timings.summary
        def measure(**kwargs):
            result = metrics(**kwargs)
            self.queue_crossing()
            return result
        def summarize():
            self.assert_sent_pair()
            return summary()
        with patch.object(self.market, 'metrics', side_effect=measure), \
             patch.object(self.trade.session_entries.timings, 'summary', side_effect=summarize):
            self.trade.step(now=self.h.case.now)
        self.assert_coherent_feedback()

    def test_crossing_is_serviced_inside_a_full_pool_scan_not_only_after_it(self):
        self.market.symbols = list(self.market.symbols)+[f'UNPRICED{i}' for i in range(64)]
        presentation = self.market.presentation_prices
        turns = []
        def present(**kwargs):
            checkpoint = kwargs['checkpoint']
            def turn():
                if not turns:
                    self.queue_crossing()
                checkpoint()
                self.assert_sent_pair()
                turns.append(True)
            return presentation(checkpoint=turn)
        with patch.object(self.market, 'presentation_prices', side_effect=present):
            self.trade.step(now=self.h.case.now)
        self.assertGreaterEqual(len(turns), 2)
        self.assert_coherent_feedback()
