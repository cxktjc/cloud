"""Real dual owner, 24 fixture symbols, bounded physical orders; no network."""
from copy import deepcopy
import threading
import time
import unittest
from unittest.mock import patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.ws_market import DualMarket
from v9711_live.execution.nonblocking_io import NetworkIO


class BoundedRotationTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade
        names = tuple(f'N{i}USDT' for i in range(24))
        cfg.SYMBOLS_FILE.write_text('\n'.join(names), encoding='utf-8')
        meta = {'symbols': {s: dict(tick='.001', step='1', min_qty='1', min_notional='5') for s in names}}
        atomic_write_json(cfg.EXCHANGE_INFO_CACHE_FILE, meta)
        self.trade.client.publish_metadata_snapshot(meta, 'bounded-rotation-fixture')
        self.market = self.trade.market = DualMarket(names, self.h.case.root/'unused.json', book_source='direct')
        for feed in self.market.quote_feeds:
            for group in feed.generation:
                feed.group_connected(group)
        self.trade._dual_subscription_sources = None
        self.h.publish(names)

    def build(self, retirements=8):
        for index in range(8):
            self.h.event(f'N{index}USDT', 1.018)
        for index in range(8, 8+retirements):
            self.h.event(f'N{index}USDT', 1.01)
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 8)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()), retirements)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()), 8+retirements)

    def terminal_group(self, symbol, *, count=2):
        rows = [r for r in self.trade.tracked.values() if r['symbol'] == symbol][:count]
        for row in rows:
            cid = row['client_order_id']
            result = dict(self.h.orders[cid], status='CANCELED')
            self.h.orders[cid] = result
            self.trade._entry_result(cid, result)

    def test_second_and_later_rotations_do_not_wait_for_previous_cancel_acks(self):
        self.build(3)
        self.assertEqual(len(self.h.batches), 11)
        self.assertEqual(len(self.trade.tracked), 22)
        self.trade.client.cancel.assert_not_called()  # All original 15s timers remain in force.
        self.assertFalse(self.trade._dual_rotation_feedback()['rotation_blocked_by_backlog'])

    def test_eighth_retirement_is_allowed_but_ninth_is_not_and_no_id_is_lost(self):
        self.build()
        original = set(self.trade.tracked)
        self.h.event('N16USDT', .99)
        self.assertEqual(len(self.h.batches), 16)
        self.assertEqual(set(self.trade.tracked), original)
        self.assertEqual(len(self.trade.tracked), 32)
        self.assertEqual(self.trade._dual_rotation_last['reason'], 'retiring_backlog')
        self.assertTrue(self.trade._dual_rotation_feedback()['rotation_blocked_by_backlog'])

    def test_full_credits_pause_cpu_polling_and_one_exact_group_release_wakes_saved_touch(self):
        self.build()
        self.h.event('N16USDT', .99)
        self.assertTrue(self.market.entry_opportunities.contains('N16USDT'))
        with patch.object(self.trade, '_admit_symbol', wraps=self.trade._admit_symbol) as admit:
            for _ in range(12):
                self.trade._service_entry_opportunities(limit=8, budget_seconds=.1)
            self.assertEqual(admit.call_count, 0)
        self.terminal_group('N0USDT', count=1)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()), 8)
        self.trade._service_entry_opportunities(limit=8, budget_seconds=.1)
        self.assertEqual(len(self.h.batches), 16)
        self.terminal_group('N0USDT')
        self.trade._service_entry_opportunities(limit=8, budget_seconds=.1)
        self.assertEqual(len(self.h.batches), 17)
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 8)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()), 16)
        self.assertTrue(any(r['symbol'] == 'N16USDT' for r in self.trade.tracked.values()))

    def test_real_vacancy_can_fill_even_while_all_retirement_credits_are_used(self):
        self.build()
        self.terminal_group('N8USDT')  # An active group, not a retirement credit.
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 7)
        self.h.event('N16USDT', 1.0185)
        self.assertEqual(len(self.h.batches), 17)
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 8)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()), 8)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()), 16)

    def test_reserved_eighth_victim_can_resume_without_waiting_for_older_seven(self):
        self.build(7)
        self.market.update('N15USDT', '1.01', int(self.h.case.now*1000))
        while not self.market.events.empty():
            tick = self.market.events.get_nowait()
            try:
                if tick is not None:
                    self.market.decide(tick, lambda _: None)
            finally:
                self.market.events.task_done()
        quote = self.market.admission_quote('N15USDT')
        self.trade._dual_admission_ceiling('N15USDT', self.trade._dual_templates['N15USDT'], quote,
            self.trade._dual_prices(), self.h.case.now)
        pending = self.trade.ledger.state['dual_pending_rotation']
        self.assertIsNotNone(pending)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()), 8)
        self.assertIsNotNone(self.trade._advance_dual_rotation(self.h.case.now))
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(self.trade.ledger.state['dual_pending_rotation'])
        self.assertEqual(len(self.h.batches), 16)
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 8)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()), 16)

    def test_unmarked_saved_victim_cannot_overflow_an_already_full_retirement_pool(self):
        self.build()
        rows = [r for r in self.trade.tracked.values() if r['symbol'] == 'N8USDT']
        plans = self.trade._dual_templates['N16USDT']
        pending = deepcopy(rows[0]['rotation_origin'])
        pending.update(victim='N8USDT', victim_bar_open_ms=self.h.case.bar,
            victims=[dict(client_order_id=r['client_order_id'], plan_key=r['plan_key']) for r in rows],
            challenger='N16USDT', challenger_plan_keys=sorted(r['plan_key'] for r in plans.values()),
            challenger_plans=self.trade._rotation_plan_signature(plans))
        self.trade.ledger.state['dual_pending_rotation'] = pending
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(self.trade.ledger.state['dual_pending_rotation'])
        self.assertFalse(any(r.get('rotation_retiring') for r in rows))
        self.assertEqual(len(self.h.batches), 16)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()), 8)

    def test_new_bar_frees_an_expired_ordinary_pair_before_draining_retired_groups(self):
        self.build()
        self.h.case.now = self.h.case.bar/1000+180
        clock, calls = [100.], []
        io = NetworkIO(workers=3, cancel_clock=lambda: clock[0])
        self.trade._network_io = self.trade.client.network_io = io
        release = threading.Event()
        self.addCleanup(release.set)
        def cancel(symbol, ids):
            calls.append((symbol, list(ids), clock[0]))
            if len(calls) == 2 and not release.wait(2):
                raise TimeoutError('offline second batch not released')
            return self.h.cancel_batch(symbol, ids)
        self.trade.client._delete_batch_orders.side_effect = cancel
        with self.trade.entry_cancel_plan():
            for cid, row in list(self.trade.tracked.items()):
                if row['symbol'] in ('N0USDT', 'N8USDT', 'N9USDT'):
                    self.trade._cancel_entry(cid, 'order_bar_expired')
        def until(predicate):
            deadline = time.perf_counter()+2
            while time.perf_counter() < deadline:
                self.trade._drain_network()
                if predicate():
                    return
                threading.Event().wait(.001)
            self.fail('offline expired-slot cancellation did not finish')
        until(lambda: len(calls) == 2 and all(cid not in self.trade.tracked for cid in calls[0][1]))
        self.assertEqual(calls[0][0], 'N8USDT')
        self.assertEqual([c[0] for c in calls], ['N8USDT', 'N9USDT'])
        self.assertEqual([c[2] for c in calls], [100., 100.])
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 7)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()), 8)
        release.set()
        until(lambda: len(calls) == 3 and all(cid not in self.trade.tracked for cid in calls[2][1]))
        self.assertEqual(calls[2][0], 'N0USDT')
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 6)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()), 7)


if __name__ == '__main__':
    unittest.main()
