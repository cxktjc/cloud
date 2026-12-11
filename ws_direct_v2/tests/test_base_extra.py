"""Real owner, durable identities and final send probes; offline exchange only."""
from copy import deepcopy
import threading
import time
import unittest
from unittest.mock import Mock

from tests import test_dual_capacity_follow as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.dual_gate import check_dual_gate
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.nonblocking_io import NetworkIO
from v9711_live.execution.submit_errors import EntrySendGateRejection


class BaseExtraTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualCapacityFollowTests('test_confirmed_signal_entry_promotes_resting_order_without_cancel_replace')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.f, self.trade = self.h.h, self.h.trade
        self.symbols = tuple(f'N{i}USDT' for i in range(6))
        self.h.publish([], self.symbols)
        for symbol in self.symbols[:2]:
            self.f.event(symbol)
            self.f.fill('NEW')
            self.f.fill('BASE')
        self.assertEqual(len(self.trade.positions), 4)
        self.assertFalse(self.trade.tracked)

    def event(self, symbol='N2USDT', price=1.018):
        self.f.event(symbol, price)

    def extra(self):
        return {cid: row for cid, row in self.trade.tracked.items() if row.get('base_extra')}

    def publish(self, targets):
        self.h.publish(targets, self.symbols)
        self.trade._load_dual_signal(self.f.case.now)
        self.trade._publish_entry_gate()

    def four_targets(self):
        return [self.h.target(symbol=f'N{i}USDT') for i in range(4)]

    def fill_extra(self, cid, fraction=1.):
        row = self.trade.tracked[cid]
        value = dict(self.f.orders[cid], status='FILLED' if fraction == 1 else 'PARTIALLY_FILLED',
                     executedQty=str(row['qty']*fraction), avgPrice=str(row['submitted_limit_price']))
        self.f.orders[cid] = value
        self.trade._entry_result(cid, value)

    def test_full_trade_with_empty_signal_places_base_only_without_waiting_for_signal_fill(self):
        self.event()
        rows = list(self.extra().values())
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row['strategy_leg'], 'BASE')
        self.assertFalse(row.get('signal_follow'))
        self.assertNotIn('pair_members', row)
        self.assertEqual(len(self.h.singles), 1)
        self.assertEqual(len(self.f.batches), 2)  # Only the two original ordinary pairs.
        self.assertEqual(row['entry_admission_mode'], 'ordinary_vacancy')

    def test_second_leg_young_funding_is_thirty_percent_not_zero_or_twenty(self):
        self.event()
        row = next(iter(self.extra().values()))
        self.assertEqual(row['sizing_weight'], .3)
        self.assertAlmostEqual(row['notional'], row['sizing_equity']*.3)

    def test_second_leg_mature_funding_is_fifty_percent(self):
        for row in self.trade.positions.values():
            row['entry_bar_open_ms'] -= 4*cfg.BAR_MS
        self.event()
        row = next(iter(self.extra().values()))
        self.assertEqual(row['sizing_weight'], .5)

    def test_extra_bypasses_three_x_and_keeps_five_usdt_minimum(self):
        self.trade.ledger.state['realized_balance'] = 7.8
        self.event()
        row = next(iter(self.extra().values()))
        self.assertGreater(self.trade.dual_book.exposure(self.trade._dual_prices()), 3*row['sizing_equity'])
        self.assertGreaterEqual(row['submitted_notional'], 5)
        self.assertEqual(len(self.h.singles), 1)
        gate = self.trade.client.entry_gate
        self.assertFalse(gate['capacity_ok'])
        self.assertTrue(gate['base_extra_ok'])

    def test_two_credits_include_pending_unknown_cancel_and_partial_exactly_once(self):
        self.event('N2USDT')
        self.event('N3USDT')
        ids = set(self.extra())
        self.assertEqual(len(ids), 2)
        first = next(iter(ids))
        self.fill_extra(first, .5)
        self.trade.tracked[first]['fate_unknown'] = True
        self.trade._cancel_entry(first, 'dual_plan_withdrawn')
        self.event('N4USDT')
        self.assertEqual(self.trade.dual_book.base_extra_keys(), ids)
        self.assertEqual(len(self.h.singles), 2)
        self.assertIn(first, self.trade.tracked)

    def test_two_filled_extras_do_not_trigger_the_old_four_leg_cancel(self):
        self.event('N2USDT')
        first = next(iter(self.extra()))
        self.fill_extra(first)
        self.event('N3USDT')
        second = next(iter(self.extra()))
        self.fill_extra(second)
        self.assertEqual(len(self.trade.positions), 6)
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 4)
        self.trade._enforce_position_cap()
        self.assertEqual(len(self.trade.positions), 6)
        self.assertFalse(self.f.closes)
        self.assertEqual(self.trade.dual_book.base_extra_keys(), {first, second})

    def test_signal_full_does_not_open_extra(self):
        self.publish(self.four_targets())
        self.event()
        self.assertFalse(self.extra())
        self.assertFalse(self.h.singles)

    def test_unknown_or_invalid_signal_capacity_is_fail_closed(self):
        for value in (None, 'bad', [dict(strategy_leg='NEW', exit_due_epoch='nan')]):
            self.h.publish([], self.symbols)
            self.f.payload['target_positions'] = value
            atomic_write_json(cfg.DESIRED_FILE, self.f.payload)
            self.trade._load_dual_signal(self.f.case.now)
            self.event()
            self.assertFalse(self.extra())

    def test_expired_model_base_does_not_falsely_occupy_signal_capacity(self):
        targets = self.four_targets()
        targets[0].update(strategy_leg='BASE', exit_due_epoch=self.f.case.now)
        self.publish(targets)
        self.event('N4USDT')
        self.assertEqual(len(self.extra()), 1)

    def test_new_only_candidate_cannot_use_extra_credit(self):
        self.h.publish([], self.symbols)
        self.f.payload['candidate_templates'] = [r for r in self.f.payload['candidate_templates']
                                                 if r['strategy_leg'] == 'NEW']
        atomic_write_json(cfg.DESIRED_FILE, self.f.payload)
        self.event()
        self.assertFalse(self.extra())
        self.assertFalse(self.h.singles)

    def test_gate_checks_extra_identity_and_never_grants_new_or_follow_permission(self):
        self.event()
        cid, row = next(iter(self.extra().items()))
        original = deepcopy(self.trade.client.entry_gate)
        self.assertFalse(check_dual_gate(original, row['symbol'], cid, row['order_bar_open_ms'], now=self.f.case.now))
        for changes in (dict(strategy_leg='NEW'), dict(signal_follow=True), dict(base_extra=False)):
            gate = deepcopy(original)
            gate['dual_entries'][cid].update(changes)
            with self.assertRaises(EntrySendGateRejection):
                check_dual_gate(gate, row['symbol'], cid, row['order_bar_open_ms'], now=self.f.case.now)

    def test_signal_full_before_final_probe_rejects_without_wire_send(self):
        self.event()
        cid, row = next(iter(self.extra().items()))
        self.publish(self.four_targets())
        with self.assertRaises(EntrySendGateRejection):
            check_dual_gate(self.trade.client.entry_gate, row['symbol'], cid, row['order_bar_open_ms'], now=self.f.case.now)
        self.trade._enforce_position_cap()
        self.assertTrue(self.trade.tracked[cid]['cancel_requested'])

    def test_duplicate_quotes_and_late_ack_do_not_allocate_more_credits(self):
        self.event()
        cid = next(iter(self.extra()))
        for _ in range(10):
            self.event()
            self.trade._entry_result(cid, self.f.orders[cid])
        self.assertEqual(len(self.h.singles), 1)
        self.assertEqual(set(self.extra()), {cid})

    def test_restart_preserves_extra_credit_price_quantity_and_bar_expiry(self):
        self.event()
        cid, row = next(iter(self.extra().items()))
        restored = DualTrade(enabled=False, nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        restored.market = self.trade.market
        for key in ('base_extra', 'qty', 'submitted_limit_price', 'exit_due_epoch', 'sizing_weight'):
            self.assertEqual(restored.tracked[cid][key], row[key])
        self.assertEqual(restored.dual_book.base_extra_keys(), {cid})
        self.assertFalse(restored.dual_book.base_extra_ready())  # Need a new validated Signal before sends.

    def test_bar_expiry_uses_existing_exact_batch_cancel_and_no_follow(self):
        self.event()
        cid = next(iter(self.extra()))
        self.f.case.now = self.f.case.bar/1000+180
        self.trade.step(now=self.f.case.now)
        self.assertNotIn(cid, self.trade.tracked)
        self.assertNotIn(cid, self.trade.positions)
        self.assertTrue(any(cid in ids for _, ids in self.f.cancel_batches))
        self.assertFalse(self.trade.dual_book.base_extra_keys())

    def test_original_bar_deadline_still_blocks_extra_final_send(self):
        self.event()
        cid, row = next(iter(self.extra().items()))
        with self.assertRaises(EntrySendGateRejection):
            check_dual_gate(self.trade.client.entry_gate, row['symbol'], cid, row['order_bar_open_ms'],
                            now=self.f.case.bar/1000+180)

    def test_original_distance_rule_is_not_bypassed(self):
        self.event(price=1.021)  # BASE gap >2.45%, even though NEW gap is only2.1%.
        self.assertFalse(self.extra())
        self.assertFalse(self.h.singles)

    def test_four_core_slots_revoke_normal_pending_but_not_extra_pending(self):
        self.event()
        cid = next(iter(self.extra()))
        self.trade._enforce_position_cap()
        self.assertNotIn('cancel_requested', self.trade.tracked[cid])
        self.assertFalse(self.trade.client.cancel.called)

    def test_normal_gross_and_all_actual_gross_are_reported_separately(self):
        self.event()
        cid = next(iter(self.extra()))
        self.fill_extra(cid)
        prices = self.trade._dual_prices()
        feedback = self.trade._base_extra_feedback(prices)
        self.assertEqual(feedback['used'], 1)
        self.assertEqual(feedback['positions'], 1)
        self.assertGreater(feedback['total_exposure'], feedback['ordinary_exposure'])

    def test_signal_refresh_does_not_rebuild_opportunity_policy_each_quote(self):
        self.event()
        policies = self.trade.market.entry_opportunities.policies
        signal = self.trade.dual_book.base_extra_signal
        for _ in range(10):
            self.trade._load_dual_signal(self.f.case.now)
        self.assertIs(self.trade.dual_book.base_extra_signal, signal)
        self.assertIs(self.trade.market.entry_opportunities.policies, policies)

    def until(self, predicate):
        deadline = time.perf_counter()+3
        while time.perf_counter() < deadline:
            self.trade._drain_network()
            if predicate():
                return
            threading.Event().wait(.001)
        self.fail('offline extra BASE scheduler did not reach expected state')

    def test_async_worker_sends_extra_despite_four_core_legs_and_high_gross(self):
        self.trade.ledger.state['realized_balance'] = 7.8
        io = NetworkIO(workers=2)
        self.trade._network_io = self.trade.client.network_io = io
        self.event()
        self.until(lambda: len(self.h.singles) == 1 and all(r.get('entry_ack_observed') for r in self.extra().values()))
        self.assertEqual(len(self.extra()), 1)
        self.assertEqual(self.h.singles[0]['symbol'], 'N2USDT')
        self.assertFalse(io.check_entry('N2USDT', next(iter(self.extra())), self.f.case.bar))

    def test_queued_unsent_extra_rechecks_signal_then_retries_without_waiting_for_signal_fill(self):
        release = threading.Event()
        io = NetworkIO(workers=2, worker_start=lambda: release.wait(2))
        self.trade._network_io = self.trade.client.network_io = io
        self.addCleanup(release.set)
        self.event()
        cid = next(iter(self.extra()))
        self.publish(self.four_targets())
        release.set()
        self.until(lambda: not io.contains(('entry', 'N2USDT', cid)))
        self.assertFalse(self.h.singles)
        self.assertNotIn(cid, self.trade.tracked)
        self.assertFalse(self.trade.dual_book.base_extra_keys())
        self.f.case.now += .3
        self.publish([])
        self.event()
        self.until(lambda: len(self.h.singles) == 1)
        self.assertEqual(len(self.extra()), 1)

    def test_confirmed_cancel_releases_credit_but_pending_cancel_does_not(self):
        self.event('N2USDT')
        self.event('N3USDT')
        cid = next(iter(self.extra()))
        self.trade._cancel_entry(cid, 'dual_plan_withdrawn')
        self.event('N4USDT')
        self.assertEqual(len(self.h.singles), 2)
        self.trade._entry_result(cid, dict(self.f.orders[cid], status='CANCELED'))
        self.event('N4USDT')
        self.assertEqual(len(self.h.singles), 3)
        self.assertEqual(len(self.trade.dual_book.base_extra_keys()), 2)

    def test_extra_exit_lock_is_separate_from_four_ordinary_slots(self):
        self.event()
        cid = next(iter(self.extra()))
        self.fill_extra(cid)
        self.trade._request_exit(cid, 'hard_stop_25')
        self.assertNotIn(cid, self.trade.positions)
        self.assertIn(cid, self.trade.ledger.state['dual_base_extra_locks'])
        self.assertNotIn(cid, self.trade.ledger.state.get('dual_slot_locks', {}))
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 4)
        self.assertEqual(self.trade.dual_book.base_extra_keys(), {cid})

    def test_signal_full_keeps_already_filled_extra_on_its_original_exit_rules(self):
        self.event()
        cid = next(iter(self.extra()))
        self.fill_extra(cid)
        due = self.trade.positions[cid]['exit_due_epoch']
        self.publish(self.four_targets())
        self.trade._enforce_position_cap()
        self.assertIn(cid, self.trade.positions)
        self.assertEqual(self.trade.positions[cid]['exit_due_epoch'], due)
        self.assertFalse(self.f.closes)

    def test_gross_only_block_can_use_extra_before_four_ordinary_legs(self):
        for cid, row in list(self.trade.positions.items()):
            if row['strategy_leg'] == 'BASE':
                self.trade._request_exit(cid, 'base_next_bar')
        self.trade.ledger.state['realized_balance'] = 7.8
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 2)
        self.event()
        self.assertEqual(len(self.extra()), 1)
        self.assertEqual(len(self.h.singles), 1)

    def test_extra_exposure_does_not_consume_ordinary_three_x_budget(self):
        self.event()
        cid = next(iter(self.extra()))
        self.fill_extra(cid)
        for key, row in list(self.trade.positions.items()):
            if row['strategy_leg'] == 'BASE' and not row.get('base_extra'):
                self.trade._request_exit(key, 'base_next_bar')
        self.trade.ledger.state['realized_balance'] = 50.
        self.h.publish([], self.symbols)
        self.f.payload['candidate_templates'] = [r for r in self.f.payload['candidate_templates']
            if r['symbol'] != 'N4USDT' or r['strategy_leg'] == 'NEW']
        atomic_write_json(cfg.DESIRED_FILE, self.f.payload)
        self.event('N4USDT', price=1.001)
        row = next(r for r in self.trade.tracked.values() if r['symbol'] == 'N4USDT')
        self.assertFalse(row.get('base_extra'))
        self.assertEqual(row['strategy_leg'], 'NEW')
        prices = self.trade._dual_prices()
        equity = self.trade.dual_book.equity(prices)
        projected = self.trade.dual_book.remaining_entry_notional(row, prices)
        self.assertLessEqual(self.trade.dual_book.exposure(prices,ordinary_only=True)+projected, 3*equity)
        self.assertGreater(self.trade.dual_book.exposure(prices)+projected, 3*equity)

    def test_opportunity_envelope_preserves_base_range_above_the_new_range(self):
        mailbox = self.trade.market.entry_opportunities
        self.assertGreaterEqual(mailbox.policies['N2USDT'].ordinary, .995*1.0245)
        self.trade.market.update('N2USDT', '1.0187', int(self.f.case.now*1000))
        self.assertTrue(mailbox.contains('N2USDT'))
        self.trade._service_entry_opportunities(limit=8, budget_seconds=.5)
        self.assertEqual(len(self.extra()), 1)
        self.assertEqual(len(self.h.singles), 1)

    def test_extra_gate_refuses_a_third_credit_even_if_local_metadata_is_forged(self):
        self.event()
        cid, row = next(iter(self.extra().items()))
        gate = deepcopy(self.trade.client.entry_gate)
        gate['base_extra_keys'] = frozenset((cid, 'other1', 'other2'))
        with self.assertRaises(EntrySendGateRejection):
            check_dual_gate(gate, row['symbol'], cid, row['order_bar_open_ms'], now=self.f.case.now)

    def test_extra_does_not_leave_an_old_pair_rotation_challenger_spinning(self):
        self.trade.ledger.state['dual_pending_rotation'] = dict(challenger='N2USDT',
            victim='N5USDT', original_group_count=4, victims=[],
            victim_bar_open_ms=self.f.case.bar,order_bar_open_ms=self.f.case.bar)
        self.event()
        self.assertEqual(len(self.extra()),1)
        self.assertIsNone(self.trade.ledger.state['dual_pending_rotation'])
        self.assertNotIn('rotation_origin',next(iter(self.extra().values())))

    def test_real_fifth_ordinary_racing_fill_leaves_only_one_extra_credit(self):
        self.trade.positions['racing-ordinary'] = dict(next(iter(self.trade.positions.values())),
            symbol='BUSDT',quantity=1.,entry_price=1.,entry_client_order_id='racing-ordinary')
        self.trade._load_dual_signal(self.f.case.now)  # Subscribe the newly owned symbol first.
        self.trade.market.update('BUSDT','1',int(self.f.case.now*1000))
        self.event('N2USDT')
        self.event('N3USDT')
        self.assertEqual(len(self.h.singles),1)
        self.assertEqual(len(self.extra()),1)


if __name__ == '__main__':
    unittest.main()
