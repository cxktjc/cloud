"""Offline completed-Signal reconciliation: exact NEW ownership and close flow."""
from copy import deepcopy
import threading
import time
import unittest
from unittest.mock import patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.client import OwnershipLedger
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.new_signal_exit import NEW_SIGNAL_ABSENT, completed_signal
from v9711_live.execution.nonblocking_io import NetworkIO
from v9711_live.execution.submit_errors import ConfirmedSubmitRejection


class NewSignalExitTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade, self.clock = self.h.trade, self.h.case
        self.entry_bar = self.clock.bar
        self.h.event()
        self.entry_row = deepcopy(next(r for r in self.trade.tracked.values() if r['strategy_leg'] == 'NEW'))
        self.cid = self.h.fill('NEW')

    def restore_unfilled_entry(self):
        pos = self.trade.positions.pop(self.cid)
        self.trade.ledger.state['realized_balance'] += pos['entry_fees']
        self.trade.tracked[self.cid] = deepcopy(self.entry_row)
        self.h.orders[self.cid].update(status='NEW', executedQty='0', avgPrice='0')
        return pos['quantity']

    def target(self, *, symbol='N0USDT', leg='NEW', bar=None):
        bar = self.entry_bar if bar is None else bar
        return dict(symbol=symbol, strategy_leg=leg, entry_bar_open_ms=bar,
            position_id=f'model:{symbol}:{bar}:{leg}', plan_key=f'{symbol}:{bar}:{leg}',
            quantity=999., limit_price=1., exit_due_epoch=bar/1000+1080)

    def snapshot(self, targets=(), *, bar=None, advance=True):
        bar = self.entry_bar+cfg.BAR_MS if bar is None else bar
        if advance:
            self.clock.now = bar/1000+1
        targets = deepcopy(list(targets))
        return dict(self.h.payload, candidate_templates=[], signal_ready=True,
            bar_open_ms=bar, generated_at_epoch=self.clock.now, expires_at_epoch=self.clock.now+30,
            signal_revision=7, target_positions=targets,
            portfolio=dict(session_id='dual-test', revision=7,
                last_processed_bar_open_ms=bar-cfg.BAR_MS,
                positions={r['position_id']: deepcopy(r) for r in targets}))

    def load(self, payload):
        atomic_write_json(cfg.DESIRED_FILE, payload)
        self.trade._load_dual_signal(self.clock.now)

    def check(self):
        self.trade._check_exits({}, self.clock.now)

    def test_completed_bar_absence_closes_only_owned_quantity_without_quote(self):
        qty = self.trade.positions[self.cid]['quantity']
        before = self.trade.ledger.state['realized_balance']
        entry = self.trade.positions[self.cid]['entry_price']
        self.load(self.snapshot())
        self.check()
        self.assertNotIn(self.cid, self.trade.positions)
        self.assertEqual(len(self.h.closes), 1)
        self.assertEqual(self.h.closes[0]['qty'], qty)
        row = next(iter(self.trade.ledger.state['dual_close_history'].values()))
        self.assertEqual(row['reason'], NEW_SIGNAL_ABSENT)
        self.assertEqual(row['new_signal_exit_evidence']['entry_bar_open_ms'], self.entry_bar)
        self.assertEqual(row['new_signal_exit_evidence']['signal_processed_bar_open_ms'], self.entry_bar)
        self.assertEqual(row['new_signal_exit_evidence']['signal_revision'], 7)
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 0)
        self.assertNotIn(self.cid, self.trade.ledger.state.get('dual_slot_locks', {}))
        self.assertFalse(self.trade.ledger.owns_client(self.cid))
        self.assertAlmostEqual(self.trade.ledger.state['realized_balance'],
                               before+qty*(1.01-entry)-qty*1.01*.0005)
        self.check()
        self.assertEqual(len(self.h.closes), 1)

    def test_matching_symbol_leg_and_bar_remains_held_despite_different_size(self):
        self.load(self.snapshot([self.target()]))
        self.check()
        self.assertIn(self.cid, self.trade.positions)
        self.assertNotIn('exit_reason', self.trade.positions[self.cid])
        self.assertFalse(self.h.closes)

    def test_same_symbol_base_does_not_count_as_new_holding(self):
        self.load(self.snapshot([self.target(leg='BASE')]))
        self.check()
        self.assertNotIn(self.cid, self.trade.positions)

    def test_other_bar_or_symbol_does_not_count_as_same_new_leg(self):
        for target in (self.target(bar=self.entry_bar-cfg.BAR_MS), self.target(symbol='N1USDT')):
            with self.subTest(target=target):
                snap = completed_signal(self.snapshot([target]), 'valid')
                self.trade._new_signal_exit_snapshot = snap
                pos = deepcopy(self.trade.positions[self.cid])
                self.assertEqual(self.trade._new_signal_exit_reason(self.cid, pos, self.clock.now),
                                 NEW_SIGNAL_ABSENT)

    def test_entry_bar_absence_is_not_yet_confirmed(self):
        self.load(self.snapshot(bar=self.entry_bar))
        self.check()
        self.assertIn(self.cid, self.trade.positions)
        self.assertFalse(self.h.closes)

    def test_new_bar_without_complete_marker_does_not_close(self):
        payload = self.snapshot()
        payload['portfolio']['last_processed_bar_open_ms'] -= cfg.BAR_MS
        self.load(payload)
        self.check()
        self.assertIn(self.cid, self.trade.positions)
        self.assertFalse(self.h.closes)

    def test_invalid_incomplete_or_disagreeing_signal_never_means_absence(self):
        base = self.snapshot()
        mutations = [
            lambda p: p.pop('target_positions'),
            lambda p: p.update(target_positions=None),
            lambda p: p.update(target_positions=''),
            lambda p: p.pop('portfolio'),
            lambda p: p['portfolio'].pop('positions'),
            lambda p: p['portfolio'].update(positions=[]),
            lambda p: p['portfolio'].update(last_processed_bar_open_ms=None),
            lambda p: p['portfolio'].update(last_processed_bar_open_ms=True),
            lambda p: p['portfolio'].update(last_processed_bar_open_ms=p['bar_open_ms']),
            lambda p: p['portfolio'].update(session_id='conflicting'),
            lambda p: p['portfolio'].update(revision=999),
            lambda p: p.update(signal_revision='7'),
            lambda p: p.update(bar_open_ms=p['bar_open_ms']+1),
            lambda p: p.update(target_positions=[None]),
            lambda p: p.update(target_positions=[self.target()]),
            lambda p: p['portfolio'].update(positions={'x': self.target()}),
            lambda p: p.update(signal_ready=False),
            lambda p: p.update(expires_at_epoch=self.clock.now-1),
            lambda p: p.update(generated_at_epoch=self.clock.now+1),
        ]
        for i, mutate in enumerate(mutations):
            with self.subTest(case=i):
                payload = deepcopy(base)
                mutate(payload)
                self.load(payload)
                self.check()
                self.assertIn(self.cid, self.trade.positions)
                self.assertFalse(self.h.closes)

    def test_malformed_or_duplicate_position_identity_fails_closed(self):
        for changes in (dict(quantity=0), dict(quantity='NaN'), dict(strategy_leg='?'),
                        dict(symbol=''), dict(entry_bar_open_ms=True),
                        dict(entry_bar_open_ms=self.entry_bar+cfg.BAR_MS)):
            with self.subTest(changes=changes):
                self.assertIsNone(completed_signal(self.snapshot([dict(self.target(), **changes)]), 'valid'))
        payload = self.snapshot([self.target()])
        payload['target_positions'].append(deepcopy(payload['target_positions'][0]))
        self.assertIsNone(completed_signal(payload, 'valid'))

    def test_stale_reader_and_invalid_status_revoke_previous_absence_snapshot(self):
        payload = self.snapshot()
        for status in ('signal_reader_stale', 'signal_source_changing', 'invalid_dual_signal'):
            with self.subTest(status=status):
                self.trade._refresh_new_signal_exit(payload, 'valid')
                self.trade._refresh_new_signal_exit(payload, status)
                self.check()
                self.assertIn(self.cid, self.trade.positions)
                self.assertFalse(self.h.closes)

    def test_cached_snapshot_expires_or_cannot_be_used_before_its_bar(self):
        payload = self.snapshot()
        self.load(payload)
        for now in (payload['bar_open_ms']/1000-1, self.clock.now+31, self.clock.now+180):
            with self.subTest(now=now):
                self.trade._check_exits({}, now)
                self.assertIn(self.cid, self.trade.positions)
                self.assertFalse(self.h.closes)

    def test_future_bar_publication_is_not_used_early(self):
        self.load(self.snapshot(bar=self.entry_bar+2*cfg.BAR_MS, advance=False))
        self.check()
        self.assertIn(self.cid, self.trade.positions)

    def test_other_actual_legs_are_not_reconciled_as_new(self):
        base = self.h.fill('BASE')
        self.trade.positions[base]['exit_due_epoch'] += 1000
        self.trade.positions[base]['base_extra'] = True
        legacy = deepcopy(self.trade.positions[base])
        legacy.update(strategy_leg='LEGACY', symbol='AUSDT')
        self.trade.positions['legacy'] = legacy
        self.load(self.snapshot())
        self.check()
        self.assertEqual(set(self.trade.positions), {base, 'legacy'})
        self.assertEqual(len(self.h.closes), 1)

    def test_unknown_close_keeps_position_slot_and_exact_cid_without_duplicate_send(self):
        self.trade.client.place_market_close.side_effect = TimeoutError('unknown close result')
        self.load(self.snapshot())
        self.check()
        pos = self.trade.positions[self.cid]
        close_cid = pos['close_client_order_id']
        self.assertEqual(pos['close_status'], 'UNKNOWN')
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 1)
        self.assertTrue(self.trade.ledger.owns_client(close_cid))
        self.trade._refresh_new_signal_exit({}, 'invalid_dual_signal')
        for _ in range(5):
            self.check()
        self.trade.client.place_market_close.assert_called_once()
        self.assertEqual(self.trade.positions[self.cid]['close_client_order_id'], close_cid)
        self.trade._close_result(self.cid, dict(symbol=pos['symbol'], clientOrderId=close_cid,
            orderId='901', status='FILLED', executedQty=str(pos['quantity']), avgPrice='1.01'))
        self.assertNotIn(self.cid, self.trade.positions)
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 0)

    def test_confirmed_close_rejection_retries_with_backoff_even_after_signal_failure(self):
        self.trade.client.place_market_close.side_effect = ConfirmedSubmitRejection('never sent')
        self.load(self.snapshot())
        self.check()
        self.assertIn(self.cid, self.trade.positions)
        self.check()
        self.trade.client.place_market_close.assert_called_once()
        self.clock.now += 5.01
        self.trade._refresh_new_signal_exit({}, 'invalid_dual_signal')
        self.trade.client.place_market_close.side_effect = self.h.close
        self.check()
        self.assertNotIn(self.cid, self.trade.positions)
        self.assertEqual(self.trade.client.place_market_close.call_count, 2)

    def test_partial_close_uses_only_remaining_quantity_and_releases_on_exact_fill(self):
        def partial(**kw):
            return dict(symbol=kw['symbol'], clientOrderId=kw['client_order_id'], orderId='902',
                        status='CANCELED', executedQty=str(kw['qty']/2), avgPrice='1.01')
        qty = self.trade.positions[self.cid]['quantity']
        self.trade.client.place_market_close.side_effect = partial
        self.load(self.snapshot())
        self.check()
        self.assertAlmostEqual(self.trade.positions[self.cid]['quantity'], qty/2)
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 1)
        self.clock.now += .26
        self.trade.client.place_market_close.side_effect = self.h.close
        self.check()
        self.assertEqual(self.h.closes[0]['qty'], qty/2)
        self.assertNotIn(self.cid, self.trade.positions)
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 0)

    def test_wrong_close_identity_never_releases_actual_position(self):
        self.trade.client.place_market_close.side_effect = TimeoutError('unknown')
        self.load(self.snapshot())
        self.check()
        pos = self.trade.positions[self.cid]
        with self.assertRaises(RuntimeError):
            self.trade._close_result(self.cid, dict(symbol='AUSDT',
                clientOrderId=pos['close_client_order_id'], status='FILLED',
                executedQty=str(pos['quantity']), avgPrice='1.01'))
        self.assertIn(self.cid, self.trade.positions)

    def test_unknown_close_and_absence_evidence_survive_restart(self):
        self.trade.client.place_market_close.side_effect = TimeoutError('unknown')
        self.load(self.snapshot())
        self.check()
        restored = OwnershipLedger(self.trade.ledger.path, self.trade.ledger.state_path)
        pos = restored.state['owned_positions'][self.cid]
        self.assertEqual(pos['exit_reason'], NEW_SIGNAL_ABSENT)
        self.assertEqual(pos['new_signal_exit_evidence']['entry_bar_open_ms'], self.entry_bar)
        self.assertEqual(pos['close_status'], 'UNKNOWN')
        restarted = DualTrade(enabled=False, nonblocking_io=False)
        self.addCleanup(restarted.shutdown_io)
        self.assertEqual(restarted.positions[self.cid]['close_client_order_id'], pos['close_client_order_id'])

    def test_close_fill_without_exact_cost_keeps_ownership_until_cost_confirmed(self):
        def unpriced(**kw):
            return dict(symbol=kw['symbol'], clientOrderId=kw['client_order_id'], orderId='903',
                        status='FILLED', executedQty=str(kw['qty']), avgPrice='0')
        self.trade.client.place_market_close.side_effect = unpriced
        qty = self.trade.positions[self.cid]['quantity']
        self.load(self.snapshot())
        self.check()
        pos = self.trade.positions[self.cid]
        self.assertEqual(pos['quantity'], qty)
        self.assertTrue(pos['close_fill_pending'])
        self.check()
        self.trade.client.place_market_close.assert_called_once()
        self.trade._close_result(self.cid, dict(symbol=pos['symbol'],
            clientOrderId=pos['close_client_order_id'], orderId='903',
            status='FILLED', executedQty=str(qty), avgPrice='1.01'))
        self.assertNotIn(self.cid, self.trade.positions)

    def test_matching_signal_then_later_withdrawal_uses_the_new_publication(self):
        payload = self.snapshot([self.target()])
        self.load(payload)
        self.check()
        self.assertIn(self.cid, self.trade.positions)
        payload = self.snapshot()
        payload['signal_revision'] = payload['portfolio']['revision'] = 8
        self.load(payload)
        self.check()
        self.assertNotIn(self.cid, self.trade.positions)

    def test_authoritative_completed_book_after_signal_restart_still_reconciles(self):
        payload = self.snapshot()
        payload['signal_session_id'] = payload['portfolio']['session_id'] = 'recovered-model'
        self.load(payload)
        self.check()
        self.assertNotIn(self.cid, self.trade.positions)

    def test_partial_entry_cancels_remainder_then_closes_racing_fill_total(self):
        qty = self.restore_unfilled_entry()
        self.h.fill('NEW', fraction=.5)
        cancel = self.h.cancel
        def racing_cancel(**kw):
            self.assertFalse(self.h.closes)
            self.h.orders[self.cid]['executedQty'] = str(qty*.75)
            return cancel(**kw)
        self.trade.client.cancel.side_effect = racing_cancel
        self.load(self.snapshot())
        self.check()
        self.trade.client.cancel.assert_called_once()
        self.assertNotIn(self.cid, self.trade.tracked)
        self.assertNotIn(self.cid, self.trade.positions)
        self.assertAlmostEqual(self.h.closes[0]['qty'], qty*.75)

    def test_cancel_unknown_retains_partial_position_and_durable_exit_until_terminal(self):
        # Start from an actual partial fill with an unresolved remainder.
        self.restore_unfilled_entry()
        self.h.fill('NEW', fraction=.5)
        self.trade.client.cancel.side_effect = TimeoutError('cancel outcome unknown')
        self.load(self.snapshot())
        self.check()
        self.assertIn(self.cid, self.trade.tracked)
        self.assertIn(self.cid, self.trade.positions)
        self.assertFalse(self.h.closes)
        restored = OwnershipLedger(self.trade.ledger.path, self.trade.ledger.state_path)
        self.assertEqual(restored.state['owned_positions'][self.cid]['exit_reason'], NEW_SIGNAL_ABSENT)
        self.trade._entry_result(self.cid, dict(self.h.orders[self.cid], status='CANCELED'))
        self.check()
        self.assertNotIn(self.cid, self.trade.positions)
        self.assertEqual(len(self.h.closes), 1)

    def test_late_fill_after_new_signal_is_closed_on_next_bounded_exit_check(self):
        self.restore_unfilled_entry()
        self.load(self.snapshot())
        # A late NEW owned fill can arrive after the publication was normalized.
        self.h.fill('NEW')
        self.check()
        self.assertNotIn(self.cid, self.trade.positions)

    def test_maintenance_detects_absence_without_any_new_market_quote(self):
        payload = self.snapshot()
        atomic_write_json(cfg.DESIRED_FILE, payload)
        self.trade._dual_last_feedback = self.clock.now
        self.trade.step()
        self.assertNotIn(self.cid, self.trade.positions)
        self.assertTrue(self.h.closes)

    def test_async_close_does_not_block_owner_or_release_capacity_before_callback(self):
        started, release, finished = threading.Event(), threading.Event(), threading.Event()
        self.trade._network_io = self.trade.client.network_io = NetworkIO(workers=2)
        self.addCleanup(release.set)
        def close(**kw):
            kw['before_send']()
            restored = OwnershipLedger(self.trade.ledger.path, self.trade.ledger.state_path)
            self.assertEqual(restored.state['owned_positions'][self.cid]['exit_reason'], NEW_SIGNAL_ABSENT)
            self.assertTrue(restored.owns_client(kw['client_order_id']))
            started.set()
            if not release.wait(2):
                raise TimeoutError('test did not release close')
            result = self.h.close(**kw)
            finished.set()
            return result
        self.trade.client.place_market_close.side_effect = close
        self.load(self.snapshot())
        self.check()
        self.assertTrue(started.wait(2))
        for _ in range(10):
            self.check()
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 1)
        self.assertIn(self.cid, self.trade.positions)
        self.trade.client.place_market_close.assert_called_once()
        release.set()
        self.assertTrue(finished.wait(2))
        self.assertIn(self.cid, self.trade.positions)  # worker cannot mutate the book
        deadline = time.monotonic()+2
        while self.cid in self.trade.positions and time.monotonic() < deadline:
            self.trade._drain_network()
            time.sleep(.002)
        self.assertNotIn(self.cid, self.trade.positions)
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 0)

    def test_normalization_only_once_per_immutable_publication(self):
        payload = self.snapshot()
        self.load(payload)
        with patch('v9711_live.execution.new_signal_exit.completed_signal',
                   side_effect=AssertionError('unchanged publication must stay cached')):
            for _ in range(30):
                self.trade._load_dual_signal(self.clock.now)
        self.assertFalse(self.h.closes)

    def test_normal_intrabar_risk_exit_keeps_existing_slot_lock(self):
        self.load(self.snapshot())
        self.trade._check_exits({'N0USDT': .7}, self.clock.now)
        history = self.trade.ledger.state['dual_close_history']
        self.assertEqual(next(iter(history.values()))['reason'], 'hard_stop_25')
        self.assertEqual(self.trade.dual_book.ordinary_slots(), 1)


if __name__ == '__main__':
    unittest.main()
