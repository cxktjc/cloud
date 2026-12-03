"""Durable leg reservation, shared-symbol partial fills and cap accounting."""
from pathlib import Path
import tempfile
import time
import unittest

from v9711_live import config as cfg
from v9711_live.execution.client import OwnershipLedger
from v9711_live.execution.dual_book import DualBook


class DualBookTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.ledger = OwnershipLedger(root/'intents.json', root/'state.json')
        self.ledger.state['realized_balance'] = 100.
        self.book = DualBook(self.ledger)
        self.bar = int(time.time()*1000)//180000*180000

    def row(self, leg, symbol='X'):
        return dict(symbol=symbol, strategy_leg=leg, order_bar_open_ms=self.bar,
                    limit_price=97.5 if leg == 'NEW' else 97., exit_due_epoch=self.bar/1000+1080)

    def reserve(self, leg, symbol='X', *, minimum=0.):
        return self.book.reserve(self.row(leg, symbol), prices={'X': 98., 'Y': 98.},
            prepare=lambda symbol, limit, amount: dict(ok=True, price=str(limit), qty=str(max(amount, minimum)/limit)))

    def test_pair_has_distinct_durable_cids_and_restart_reservations(self):
        self.ledger.enable_background(incremental=True)
        try:
            with self.ledger.batch_saves(), self.ledger.dispatch_group():
                new, base = self.reserve('NEW'), self.reserve('BASE')
            receipt = self.ledger.flush_pending().result(2)
            self.assertEqual(receipt.reservations, frozenset(('X', r['client_order_id']) for r in (new, base)))
            restored = OwnershipLedger(self.ledger.path, self.ledger.state_path)
            self.assertEqual(len(restored.state['tracked_orders']), 2)
            self.assertTrue(all(restored.owns_client(row['client_order_id']) for row in (new, base)))
        finally:
            self.ledger.close_background()

    def test_partial_fill_counts_only_filled_quantity_and_one_position_leg(self):
        row = self.reserve('NEW')
        key = row['book_key']
        self.book.positions[key] = dict(row, quantity=row['qty']/2, entry_price=97.5)
        self.assertEqual(len(self.book.occupied()), 1)
        self.assertAlmostEqual(self.book.exposure({'X': 98.}), row['qty']/2*98.)
        row.update(cancel_requested=True,fate_unknown=True)
        self.assertAlmostEqual(self.book.exposure({'X': 98.}), row['qty']/2*98.)

    def test_duplicate_leg_and_different_bar_stay_blocked_without_pending_gross_reservation(self):
        self.assertIsNotNone(self.reserve('NEW'))
        self.assertIsNone(self.reserve('NEW'))
        self.assertEqual(self.book.last_entry_check['reason'],'same_leg_already_occupied')
        self.bar += 180000
        self.assertIsNone(self.reserve('BASE'))
        self.assertEqual(self.book.last_entry_check['reason'],'cross_bar_same_symbol')
        self.assertIsNotNone(self.reserve('NEW', symbol='Y', minimum=260.))
        self.assertEqual(self.book.exposure({}),0.)
        self.assertEqual(len(self.book.orders), 2)

    def test_base_zero_weight_is_distinct_from_cross_bar_and_full_slots(self):
        self.book.positions.update({str(i):dict(symbol=str(i),strategy_leg='NEW',
            entry_bar_open_ms=self.bar,quantity=1.,entry_price=1.) for i in range(3)})
        prepare = lambda *a: self.fail('zero weight must not prepare a quantity')
        result = self.book.check_entry(self.row('BASE'),prices={},prepare=prepare)
        self.assertEqual(result['reason'],'position_weight_zero')
        self.assertFalse(result['ok'])

    def test_minimum_uplift_checks_one_order_after_fill_without_summing_pending_orders(self):
        self.ledger.state['realized_balance'] = 2.
        self.assertIsNotNone(self.reserve('NEW',minimum=5.))
        self.assertIsNotNone(self.reserve('BASE',minimum=5.))
        self.assertEqual(self.book.exposure({}),0.)
        self.assertEqual(len(self.book.orders),2)
        self.assertIsNone(self.reserve('NEW','Y',minimum=7.))
        self.assertEqual(self.book.last_entry_check['reason'],'filled_plus_entry_gross_cap')

    def test_exact_three_x_boundary_is_inclusive_and_larger_rounded_quantity_is_rejected(self):
        row = self.row('NEW')
        def prepare(exposure):
            return lambda *a:dict(ok=True,price='97.5',qty=str(exposure/98.))
        self.assertTrue(self.book.check_entry(row,prices={'X':98.},prepare=prepare(300.))['ok'])
        check = self.book.check_entry(row,prices={'X':98.},prepare=prepare(300.01))
        self.assertFalse(check['ok'])
        self.assertEqual(check['reason'],'filled_plus_entry_gross_cap')

    def test_legacy_slots_migrate_without_repricing_and_block_new_dual_exposure(self):
        ledger = OwnershipLedger(self.ledger.path.parent/'oldi', self.ledger.path.parent/'olds')
        pos = dict(symbol='X', quantity=2., entry_price=3., entry_client_order_id='owned_entry',
                   exit_due_epoch=12345., close_client_order_id='old_close', close_status='UNKNOWN')
        ledger.state['owned_positions']['X'] = dict(pos)
        book = DualBook(ledger)
        migrated = book.positions['owned_entry']
        for key, value in pos.items():
            self.assertEqual(migrated[key], value)
        self.assertEqual(migrated['strategy_leg'], 'LEGACY')
        self.assertIsNone(book.reserve(self.row('NEW'), prices={'X': 3.}, prepare=lambda *a: self.fail('legacy exposure must drain')))

    def test_four_stopped_slot_locks_block_new_orders_until_next_bar(self):
        self.ledger.state['dual_slot_locks'] = {str(i): time.time()+10 for i in range(4)}
        self.assertIsNone(self.reserve('NEW'))
        self.ledger.state['dual_slot_locks'] = {str(i): time.time()-1 for i in range(4)}
        self.assertIsNotNone(self.reserve('NEW'))

    def tiny_order(self, leg, symbol, *, follow=False):
        candidate = dict(self.row(leg,symbol),signal_follow=follow)
        return self.book.reserve(candidate,prices={},
            prepare=lambda *a:dict(ok=True,price=str(a[1]),qty='.01'))

    def test_user_snapshot_is_three_pending_groups_and_zero_position_slots(self):
        for symbol,leg in (('XTZ','NEW'),('XTZ','BASE'),('CAP','BASE'),('HANA','NEW')):
            self.assertIsNotNone(self.tiny_order(leg,symbol))
        self.assertEqual(len(self.book.pending_groups()),3)
        self.assertEqual(len(self.book.orders),4)
        self.assertEqual(self.book.reserved_slots(),0)
        self.assertIsNotNone(self.tiny_order('BASE','HANA'))
        self.assertEqual(len(self.book.pending_groups()),3)

    def test_eight_pairs_and_three_individual_follows_have_separate_caps(self):
        for i in range(8):
            self.assertIsNotNone(self.tiny_order('NEW',str(i)))
        for i in range(8):
            self.assertIsNotNone(self.tiny_order('BASE',str(i)))
        self.assertEqual(len(self.book.orders),16)
        self.assertIsNone(self.tiny_order('NEW','ninth'))
        self.assertEqual(self.book.last_entry_check['reason'],'pending_groups_full')
        for i in range(3):
            self.assertIsNotNone(self.tiny_order('NEW','follow'+str(i),follow=True))
        self.assertIsNone(self.tiny_order('BASE','follow0',follow=True))
        self.assertEqual(self.book.last_entry_check['reason'],'follow_orders_full')
        self.assertEqual((len(self.book.pending_groups()),self.book.follow_count()),(8,3))
        self.assertEqual(self.book.reserved_slots(),0)
        self.assertEqual(len(self.book.orders),19)
        self.assertEqual(self.book.exposure({}),0.)

    def test_cancel_unknown_partial_and_different_bars_keep_the_correct_reservations(self):
        new = self.tiny_order('NEW','X')
        base = self.tiny_order('BASE','X')
        new.update(cancel_requested=True,fate_unknown=True)
        self.book.positions[new['book_key']] = dict(new,entry_bar_open_ms=self.bar,
            quantity=.005,entry_price=97.5)
        self.assertEqual((len(self.book.pending_groups()),self.book.reserved_slots()),(1,1))
        self.book.orders.pop(base['book_key'])
        self.assertEqual(len(self.book.pending_groups()),1)
        self.bar += cfg.BAR_MS
        self.assertIsNone(self.tiny_order('BASE','X'))
        self.assertEqual(self.book.last_entry_check['reason'],'cross_bar_same_symbol')
        self.book.orders.pop(new['book_key'])
        self.assertEqual((len(self.book.pending_groups()),self.book.reserved_slots()),(0,1))

    def test_follow_count_does_not_reduce_normal_capacity_or_bypass_gross_limit(self):
        for i in range(3):
            self.assertIsNotNone(self.tiny_order('NEW',str(i),follow=True))
        for i in range(8):
            self.assertIsNotNone(self.tiny_order('BASE','normal'+str(i)))
        self.assertEqual((len(self.book.pending_groups()),self.book.follow_count()),(8,3))
        self.ledger.state['realized_balance'] = .1
        check = self.book.check_entry(dict(self.row('BASE','0'),signal_follow=True),prices={},
            prepare=lambda *a:dict(ok=True,price='97',qty='1'))
        self.assertEqual(check['reason'],'follow_orders_full')
        self.book.orders.pop(next(k for k,r in self.book.orders.items() if r.get('signal_follow')))
        check = self.book.check_entry(dict(self.row('NEW','extra'),signal_follow=True),prices={},
            prepare=lambda *a:dict(ok=True,price='97.5',qty='1'))
        self.assertEqual(check['reason'],'filled_plus_entry_gross_cap')

    def test_pending_entries_do_not_advance_the_actual_position_sizing_ladder(self):
        first = self.reserve('BASE','X')
        second = self.reserve('BASE','Y')
        self.assertEqual((first['sizing_weight'],second['sizing_weight']),(.5,.5))

    def test_pair_either_leg_admits_both_cids_without_reserving_pending_exposure(self):
        self.ledger.state['realized_balance'] = 2.
        prepare = lambda symbol,limit,amount:dict(ok=True,price=str(limit),
            qty='.060' if limit==97.5 else '.063')
        rows = self.book.reserve_pair([self.row('NEW'),self.row('BASE')],
                                     prices={'X':98.},prepare=prepare)
        self.assertEqual(len(rows),2)
        self.assertEqual(rows[0]['pair_admitted_by'],['NEW'])
        self.assertEqual(rows[0]['pair_members'],rows[1]['pair_members'])
        self.assertEqual(len(set(rows[0]['pair_members'])),2)
        self.assertGreater(rows[1]['qty']*98.,6.)
        self.assertEqual(self.book.exposure({'X':98.}),0.)
        restored = OwnershipLedger(self.ledger.path,self.ledger.state_path)
        self.assertEqual(set(restored.state['tracked_orders']),set(rows[0]['pair_members']))

    def test_pair_requires_two_available_position_slots(self):
        self.book.positions.update({str(i):dict(symbol=f'H{i}',strategy_leg='NEW',
            entry_bar_open_ms=self.bar,quantity=1.,entry_price=1.) for i in range(3)})
        prepare = lambda *args:self.fail('full pair must be rejected before sizing')
        rows = self.book.reserve_pair([self.row('NEW'),self.row('BASE')],prices={},prepare=prepare)
        self.assertIsNone(rows)
        self.assertEqual(self.book.last_entry_check['reason'],'position_slots_full')
        self.assertEqual(self.book.last_entry_check['required_slots'],2)
        self.assertEqual(self.book.last_entry_check['available_slots'],1)
        self.assertFalse(self.book.orders)
        self.assertFalse(self.ledger.intents)

    def test_pair_invalid_other_quantity_never_allocates_or_sends_a_singleton(self):
        def prepare(symbol,limit,amount):
            return dict(ok=True,price=str(limit),qty='.5') if limit==97.5 else dict(ok=False,reason='invalid filter')
        rows = self.book.reserve_pair([self.row('NEW'),self.row('BASE')],prices={'X':98.},prepare=prepare)
        self.assertIsNone(rows)
        self.assertFalse(self.book.orders)
        self.assertFalse(self.ledger.intents)
        self.assertEqual(self.book.last_entry_check['paired_blocking_leg'],'BASE')

    def test_play_new_with_one_position_and_four_pending_orders_is_not_blocked_by_their_amounts(self):
        equity = 16.91615477379999
        self.ledger.state['realized_balance'] = equity
        mark = 8.6/10044
        self.book.positions['ckb'] = dict(symbol='CKB',strategy_leg='BASE',
            entry_bar_open_ms=self.bar,quantity=10044.,entry_price=mark)
        for symbol,leg in (('POWER','NEW'),('POWER','BASE'),('LQTY','NEW'),('LQTY','BASE')):
            row = self.tiny_order(leg,symbol)
            # Even old checkpoints with large reservation metadata do not
            # reserve current gross room, regardless of pending cancel/fate.
            row.update(reserved_notional=10000.,cancel_requested=True,fate_unknown=True)
        candidate = dict(self.row('NEW','PLAY'),limit_price=.00653785)
        prices = {'CKB':mark,'PLAY':.006607}
        check = self.book.check_entry(candidate,prices=prices,
            prepare=lambda *a:dict(ok=True,price='.006537',qty='1294'))
        self.assertTrue(check['ok'])
        self.assertAlmostEqual(self.book.exposure(prices),8.6)
        self.assertAlmostEqual(check['reserve'],8.549458)
        self.assertEqual((len(self.book.pending_groups()),self.book.reserved_slots()),(2,1))
