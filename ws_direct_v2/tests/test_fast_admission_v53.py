import unittest
from unittest.mock import patch

from tests import test_dual_rotation as rotation
from tests import test_entry_opportunities as opportunities


class RotationBounds(unittest.TestCase):
    def setUp(self):
        self.case = rotation.DualRotationTests('test_pair_uses_new_anchor_instead_of_deeper_base_gap')
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.case.build()
        self.t = self.case.trade
        self.m = self.t.market
        self.send = self.case.h.event

    def test_improvement_after_repeated_negative_result(self):
        self.send('N8USDT', 1.0175)
        with patch.object(self.m, 'entry_prices', wraps=self.m.entry_prices) as prices:
            self.send('N8USDT', 1.0174)
            prices.assert_not_called()
            self.case.quote('N0USDT', 1.035)
            self.send('N8USDT', 1.0173)
            self.assertTrue(prices.called)
        self.assertEqual(self.case.origin()['victim'], 'N0USDT')

    def test_touch_after_repeated_negative_result(self):
        self.send('N8USDT', 1.0175)
        self.send('N8USDT', 1.0174)
        self.send('N8USDT', .999)
        self.assertEqual(len(self.case.h.batches), 9)

    def test_cross_source_improvement_not_hidden(self):
        self.send('N8USDT', 1.0175)
        self.m.book.group_connected(1)
        self.m.update_book('N8USDT', '1.001', '2', int(self.case.h.case.now*1000), 1)
        self.assertFalse(self.t._repeat_distance_block('N8USDT', self.m.latest_ingress['N8USDT'],
                                                       self.case.h.case.now))
        self.send('N8USDT', 1.0176)
        self.assertEqual(len(self.case.h.batches), 9)

    def test_layout_invalidated_on_partial_retirement_and_promotion(self):
        self.assertEqual(len(self.t._rotation_layout()[0]), 8)
        a,b = [row for row in self.t.tracked.values() if row['symbol'] == 'N0USDT']
        a.update(rotation_retiring=True, cancel_requested=True)
        self.assertEqual(len(self.t._rotation_layout()[0]), 8)
        b.update(rotation_retiring=True)
        self.assertEqual(len(self.t._rotation_layout()[0]), 8)
        b.update(cancel_requested=True)
        self.assertEqual(len(self.t._rotation_layout()[0]), 7)
        for row in self.t.tracked.values():
            if row['symbol'] == 'N1USDT':
                row.update(signal_follow=True)
        self.assertEqual(len(self.t._rotation_layout()[0]), 6)

    def test_live_and_processed_bounds_are_not_shared(self):
        anchors = self.t._rotation_layout()[2]
        before = self.m.incumbent_upper_gap(anchors, live=False)
        self.m.update('N0USDT','1.08',int(self.case.h.case.now*1000))
        self.assertGreater(self.m.incumbent_upper_gap(anchors, live=True), before)
        self.assertEqual(self.m.incumbent_upper_gap(anchors, live=False), before)


class Pressure(unittest.TestCase):
    def setUp(self):
        self.case = opportunities.EntryOpportunityTests('test_full_queue_retains_near_then_rebound_and_sends_original_pair')
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.m = self.case.market
        self.q = self.m.events
        self.assertTrue(self.q.empty())
        self.initial_unfinished = self.q.unfinished_tasks
        self.q.maxsize = 1

    def drain(self):
        seen = []
        while not self.q.empty():
            tick = self.q.get_nowait()
            if tick is not None:
                self.m.decide(tick, lambda event: seen.append((event.symbol, event.price)))
            self.q.task_done()
        self.assertEqual(self.q.unfinished_tasks, self.initial_unfinished)
        return seen

    def test_saturation_preserves_other_symbols_and_last_live_state(self):
        generation = dict(self.m.generation)
        self.case.put('N0USDT', 1.015)
        for i in range(100):
            self.case.put(price=1.01+i*.0001)
        self.case.put(price=1.09)
        self.assertEqual(self.m.generation, generation)
        self.assertEqual(len(self.q._pressure_latest), 1)
        self.assertEqual(self.drain(), [('N0USDT','1.015'),('N8USDT','1.09')])
        self.assertEqual(self.m.processed['N8USDT'].price, '1.09')
        self.assertTrue(self.case.box.contains('N8USDT'))

    def test_real_disconnect_still_fences_deferred_prices(self):
        self.case.put('N0USDT', 1.015)
        self.case.put(price=1.012)
        self.m.group_failed(1, 'disconnected')
        self.m.group_connected(1)
        self.assertFalse(self.drain())
        self.assertFalse(self.case.box.pending_hint)

    def test_disconnect_keeps_only_real_touch_evidence(self):
        original = self.m.processed['N8USDT']
        self.case.put('N0USDT', 1.015)
        self.case.put(price=.99)
        self.m.group_failed(1, 'disconnected')
        self.m.group_connected(1)
        self.assertEqual(self.drain(), [('N8USDT', '0.99')])
        self.assertIs(self.m.processed['N8USDT'], original)
        self.assertNotEqual(original.generation, self.m.generation[1])
        self.assertFalse(self.case.box.pending_hint)
