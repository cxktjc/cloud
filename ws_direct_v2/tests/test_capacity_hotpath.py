"""Capacity shortcuts retain opportunity evidence and revoke exact sends safely."""
from copy import deepcopy
import unittest
from unittest.mock import patch

from tests import test_base_extra as fixtures
from v9711_live import config as cfg


class CapacityHotpathTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.BaseExtraTests('test_full_trade_with_empty_signal_places_base_only_without_waiting_for_signal_fill')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade, self.clock = self.h.trade, self.h.f.case

    def fill_extra_credits(self):
        for symbol in ('N2USDT', 'N3USDT'):
            self.h.event(symbol)
            cid = next(cid for cid, r in self.h.extra().items() if r['symbol'] == symbol)
            self.h.fill_extra(cid)
        self.assertEqual(len(self.trade.positions), 6)
        self.assertFalse(self.trade.tracked)

    def capture(self, symbol='N4USDT'):
        self.trade.market.update(symbol, '.99', int(self.clock.now*1000))
        box = self.trade.market.entry_opportunities
        self.assertTrue(box.contains(symbol))
        return box

    def test_no_pending_identity_needs_no_cap_gate_or_revaluation(self):
        before = self.trade.client.entry_gate
        with patch.object(self.trade, '_publish_entry_gate', side_effect=AssertionError('no entry to revoke')), \
             patch.object(self.trade.market, 'risk_prices', side_effect=AssertionError('no entry valuation')):
            for _ in range(30):
                self.trade._enforce_position_cap()
        self.assertIs(self.trade.client.entry_gate, before)
        self.assertEqual(len(self.trade.positions), 4)

    def test_owned_base_fast_identity_does_not_scan_extra_capacity(self):
        self.h.event()
        # First turn installs the exact original BASE cache.
        self.trade._admit_symbol('N2USDT', None, self.clock.now)
        with patch.object(self.trade, '_base_extra_plans', side_effect=AssertionError('incumbent BASE')), \
             patch.object(self.trade.market, 'admission_quote', side_effect=AssertionError('already owned')):
            for _ in range(30):
                self.assertFalse(self.trade._admit_symbol('N2USDT', None, self.clock.now))

    def test_owned_new_without_extra_lane_needs_no_capacity_scan(self):
        self.h.publish(self.h.four_targets())
        row = next(p for p in self.trade.positions.values()
                   if p['symbol'] == 'N0USDT' and p['strategy_leg'] == 'NEW')
        self.trade._dual_owned_admission['N0USDT'] = self.trade._dual_templates['N0USDT'], row, row['plan_key']
        with patch.object(self.trade, '_base_extra_plans', side_effect=AssertionError('Signal forbids extra')):
            for _ in range(30):
                self.assertFalse(self.trade._admit_symbol('N0USDT', None, self.clock.now))

    def test_owned_new_still_checks_an_eligible_extra_base_lane(self):
        row = next(p for p in self.trade.positions.values()
                   if p['symbol'] == 'N0USDT' and p['strategy_leg'] == 'NEW')
        self.trade._dual_owned_admission['N0USDT'] = self.trade._dual_templates['N0USDT'], row, row['plan_key']
        with patch.object(self.trade, '_base_extra_plans', wraps=self.trade._base_extra_plans) as check:
            self.assertFalse(self.trade._admit_symbol('N0USDT', None, self.clock.now))
        check.assert_called_once()  # The real BASE already held then prevents a duplicate.

    def test_replaced_cached_base_row_does_not_skip_fresh_identity_check(self):
        self.h.event()
        self.trade._admit_symbol('N2USDT', None, self.clock.now)
        cid = next(iter(self.h.extra()))
        self.trade.tracked[cid] = dict(self.trade.tracked[cid])
        with patch.object(self.trade, '_base_extra_plans', wraps=self.trade._base_extra_plans) as check:
            self.assertFalse(self.trade._admit_symbol('N2USDT', None, self.clock.now))
        check.assert_called_once()
        self.assertIs(self.trade._dual_owned_admission['N2USDT'][1], self.trade.tracked[cid])

    def test_full_capacity_checks_no_quotes_rotation_or_quantity_preparation(self):
        self.fill_extra_credits()
        with patch.object(self.trade.market, 'admission_quote', side_effect=AssertionError('capacity cannot admit')), \
             patch.object(self.trade, '_dual_admission_ceiling', side_effect=AssertionError('no rotation possible')), \
             patch.object(self.trade.client, 'prepare_limit', side_effect=AssertionError('no quantity needed')):
            self.assertFalse(self.trade._admit_symbol('N4USDT', None, self.clock.now))
        self.assertIn('N4USDT', self.trade._dual_capacity_wait)
        self.assertEqual(self.trade.dual_book.last_entry_check['reason'], 'position_slots_full')
        self.assertEqual(len(self.h.h.singles), 2)

    def test_capacity_rejection_snapshot_is_lazy_and_retained_once_per_leg(self):
        self.fill_extra_credits()
        with patch.object(self.trade.dual_book, 'rejection_snapshot',
                          wraps=self.trade.dual_book.rejection_snapshot) as snapshot:
            self.assertFalse(self.trade._admit_symbol('N4USDT', None, self.clock.now))
            self.assertEqual(snapshot.call_count, 2)
            with patch.object(self.trade, '_dual_prices', side_effect=AssertionError('unchanged first evidence')):
                for _ in range(30):
                    self.assertFalse(self.trade._admit_symbol('N4USDT', None, self.clock.now))
            self.assertEqual(snapshot.call_count, 2)
        self.assertEqual(list(self.trade._dual_capacity_wait), ['N4USDT'])

    def test_completed_plan_is_not_relabelled_as_a_capacity_waiter(self):
        self.fill_extra_credits()
        key = self.trade._dual_templates['N4USDT']['NEW']['plan_key']
        self.trade.ledger.state['dual_entry_outcomes'][key] = dict(status='FILLED', retry=False)
        with patch.object(self.trade.dual_book, 'rejection_snapshot', side_effect=AssertionError('completed plan')):
            self.assertFalse(self.trade._admit_symbol('N4USDT', None, self.clock.now))
        self.assertNotIn('N4USDT', self.trade._dual_capacity_wait)

    def test_unknown_extra_orders_keep_credits_and_exact_tracking(self):
        self.h.event('N2USDT')
        self.h.event('N3USDT')
        ids = set(self.h.extra())
        for cid in ids:
            self.trade.tracked[cid]['fate_unknown'] = True
        self.assertFalse(self.trade._admit_symbol('N4USDT', None, self.clock.now))
        self.assertEqual(self.trade.dual_book.base_extra_keys(), ids)
        self.assertEqual(set(self.trade.tracked), ids)
        self.assertEqual(len(self.h.h.singles), 2)

    def test_exact_extra_release_immediately_reenables_new_base_only(self):
        self.fill_extra_credits()
        self.assertFalse(self.trade._admit_symbol('N4USDT', None, self.clock.now))
        cid = next(cid for cid, p in self.trade.positions.items() if p.get('base_extra'))
        self.trade._request_exit(cid, 'base_next_bar')
        self.h.event('N4USDT')
        self.assertEqual(len(self.h.h.singles), 3)
        rows = [r for r in self.trade.tracked.values() if r['symbol'] == 'N4USDT']
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0]['base_extra'])
        self.assertEqual(rows[0]['strategy_leg'], 'BASE')

    def test_two_ordinary_releases_reenable_the_normal_paired_path(self):
        self.fill_extra_credits()
        self.assertFalse(self.trade._admit_symbol('N4USDT', None, self.clock.now))
        for cid, pos in tuple(self.trade.positions.items()):
            if pos['symbol'] == 'N0USDT':
                self.trade._request_exit(cid, 'new_max_6_bars')
        self.h.event('N4USDT', 1.01)
        rows = [r for r in self.trade.tracked.values() if r['symbol'] == 'N4USDT']
        self.assertEqual({r['strategy_leg'] for r in rows}, {'NEW', 'BASE'})
        self.assertTrue(all(not r.get('base_extra') for r in rows))

    def test_fresh_signal_can_open_extra_lane_after_full_signal_rejection(self):
        self.h.publish(self.h.four_targets())
        self.assertFalse(self.trade._admit_symbol('N4USDT', None, self.clock.now))
        self.h.publish([])
        self.h.event('N4USDT')
        self.assertEqual(len(self.h.h.singles), 1)
        self.assertTrue(next(iter(self.h.extra().values()))['base_extra'])

    def test_new_empty_book_shortcut_does_not_hide_hard_stop_exits(self):
        self.assertFalse(self.trade.tracked)
        self.h.event('N0USDT', .7)
        self.assertFalse(any(p['symbol'] == 'N0USDT' for p in self.trade.positions.values()))
        self.assertEqual(len(self.h.f.closes), 2)

    def test_pending_extra_still_revokes_on_signal_full(self):
        self.h.event()
        cid = next(iter(self.h.extra()))
        self.h.publish(self.h.four_targets())
        self.trade._enforce_position_cap()
        self.assertTrue(self.trade.tracked[cid]['cancel_requested'])
        self.assertNotIn(cid, self.trade.client.entry_gate['allowed'])

    def test_expired_plan_creates_no_capacity_wait_or_new_order(self):
        self.fill_extra_credits()
        self.clock.now = self.clock.bar/1000+cfg.BAR_MS/1000
        self.assertFalse(self.trade._admit_symbol('N4USDT', None, self.clock.now))
        self.assertNotIn('N4USDT', self.trade._dual_capacity_wait)
        self.assertEqual(len(self.h.h.singles), 2)

    def test_exhausted_mailbox_preserves_proof_without_repeated_claims(self):
        self.fill_extra_credits()
        box = self.capture()
        before = box.claimed
        with patch.object(self.trade, '_admit_symbol', side_effect=AssertionError('no capacity')):
            for _ in range(10):
                self.trade._service_entry_opportunities()
        self.assertTrue(box.contains('N4USDT'))
        self.assertEqual(box.claimed, before)
        self.assertEqual(box.next_due(), float('inf'))

    def test_exact_exit_wakes_paused_mailbox_and_sends_retained_base_opportunity(self):
        self.fill_extra_credits()
        box = self.capture()
        self.trade._service_entry_opportunities()
        self.assertEqual(box.next_due(), float('inf'))
        cid = next(cid for cid, p in self.trade.positions.items() if p.get('base_extra'))
        self.trade._request_exit(cid, 'base_next_bar')
        self.assertLessEqual(box.next_due(), self.clock.now)
        self.trade._service_entry_opportunities(limit=8, budget_seconds=.1)
        self.assertEqual(len(self.h.h.singles), 3)
        self.assertEqual(self.h.h.singles[-1]['symbol'], 'N4USDT')

    def test_full_ordinary_groups_pause_extra_only_mailbox_without_dropping_proof(self):
        box = self.capture()
        with patch.object(self.trade.dual_book, 'pending_groups', return_value=set(range(8))), \
             patch.object(self.trade, '_admit_symbol', side_effect=AssertionError('extra needs real vacancy')):
            self.assertEqual(self.trade._service_entry_opportunities(), 0)
        self.assertTrue(box.contains('N4USDT'))
        self.assertEqual(box.next_due(), float('inf'))

    def test_racing_ordinary_fifth_fill_plus_one_extra_pauses_at_physical_six(self):
        self.h.event()
        row = deepcopy(next(p for p in self.trade.positions.values() if p['strategy_leg'] == 'NEW'))
        self.trade.positions['racing-fill'] = dict(row, symbol='N5USDT', entry_client_order_id='racing-fill')
        box = self.capture()
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 5)
        self.assertEqual(len(self.trade.dual_book.base_extra_keys()), 1)
        with patch.object(self.trade, '_admit_symbol', side_effect=AssertionError('physical six full')):
            self.assertEqual(self.trade._service_entry_opportunities(), 0)
        self.assertTrue(box.contains('N4USDT'))
        self.assertEqual(box.next_due(), float('inf'))


if __name__ == '__main__':
    unittest.main()
