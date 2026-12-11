"""One unavailable incumbent must not freeze unrelated safe rotation victims."""
import unittest
from copy import deepcopy
from unittest.mock import patch

from tests import test_dual_rotation as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.dual_gate import check_dual_gate
from v9711_live.execution.dual_diagnostics import rotation_lines, rotation_blocker_text
from v9711_live.execution.submit_errors import EntrySendGateRejection


class RotationBlockerIsolationTests(unittest.TestCase):
    def setUp(self):
        self.r = fixtures.DualRotationTests('test_full_eight_groups_send_new_batch_before_any_cancel_ack')
        self.r.setUp()
        self.addCleanup(self.r.doCleanups)
        self.h, self.trade = self.r.h, self.r.trade

    def isolated(self, field, value):
        self.r.build()
        old = [r for r in self.trade.tracked.values() if r['symbol'] == 'N0USDT']
        for row in old:
            row[field] = value
        self.h.event('N8USDT', .99)
        self.assertEqual(len(self.h.batches), 9)
        self.assertEqual(self.r.origin()['victim'], 'N7USDT')
        self.assertTrue(all(r['client_order_id'] in self.trade.tracked for r in old))
        if field != 'cancel_requested':
            self.assertFalse(any(r.get('cancel_requested') for r in old))
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 8)

    def test_unknown_group_is_retained_but_does_not_block_healthy_victims(self):
        self.isolated('fate_unknown', True)

    def test_unacknowledged_group_is_not_selected_and_does_not_block_others(self):
        self.isolated('entry_ack_observed', False)

    def test_unrelated_ordinary_cancel_keeps_its_slot_without_freezing_others(self):
        self.isolated('cancel_requested', True)

    def test_missing_quote_only_excludes_that_incumbent(self):
        self.r.build()
        original = self.trade.market.entry_prices
        def prices(symbols=None):
            return {s: p for s, p in original(symbols).items() if s != 'N0USDT'}
        with patch.object(self.trade.market, 'entry_prices', side_effect=prices):
            self.h.event('N8USDT', .99)
        self.assertEqual(len(self.h.batches), 9)
        self.assertEqual(self.r.origin()['victim'], 'N7USDT')
        self.assertTrue(all(not r.get('cancel_requested') for r in self.trade.tracked.values()
                            if r['symbol'] == 'N0USDT'))

    def test_retained_touch_mailbox_also_rotates_without_waiting_for_an_unrelated_ack(self):
        self.r.build()
        for row in self.trade.tracked.values():
            if row['symbol'] == 'N0USDT':
                row['entry_ack_observed'] = False
        self.trade.market.update('N8USDT', '.99', int(self.h.case.now*1000))
        self.assertGreaterEqual(self.trade._service_entry_opportunities(limit=8, budget_seconds=.1), 1)
        self.assertEqual(self.r.origin()['victim'], 'N7USDT')
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 8)

    def test_all_unsafe_groups_still_block_with_an_explicit_reason(self):
        self.r.build()
        original = set(self.trade.tracked)
        for row in self.trade.tracked.values():
            row['fate_unknown'] = True
        self.h.event('N8USDT', .99)
        self.assertEqual(len(self.h.batches), 8)
        self.assertEqual(set(self.trade.tracked), original)
        self.assertEqual(self.trade._dual_rotation_last['reason'], 'no_rotatable_incumbent')
        self.assertEqual(len(self.trade._dual_rotation_last['blocked_groups']), 8)
        text = '\n'.join(rotation_lines(dict(last=self.trade._dual_rotation_last)))
        self.assertIn('没有可安全替换的旧组', text)
        self.assertIn('N0USDT:结果未知', text)
        self.assertIn('原CID及名额仍保留', text)

    def test_all_missing_quotes_are_not_guessed_or_turned_into_a_generic_capacity_error(self):
        self.r.build()
        with patch.object(self.trade.market, 'entry_prices', return_value={}):
            self.h.event('N8USDT', .99)
        self.assertEqual(len(self.h.batches), 8)
        self.assertEqual(self.trade._dual_rotation_last['reason'], 'no_rotatable_incumbent')
        self.assertEqual(set(self.trade._dual_rotation_last['blocked_groups'].values()), {'quote_unavailable'})

    def test_ordinary_owner_cannot_register_inside_the_old_post_bar_grace(self):
        self.trade._load_dual_signal(self.h.case.now)
        self.r.quote('N8USDT', .99)
        tick = self.trade.market.latest_ingress['N8USDT']
        self.h.case.now = self.h.case.bar/1000+180.041
        # Isolate admission from the input reader: this is still the previous
        # valid published plan, exactly the boundary race seen in production.
        self.assertFalse(self.trade._admit_symbol('N8USDT', tick, self.h.case.now))
        self.assertFalse(self.h.batches)
        self.assertFalse(self.trade.tracked)

    def test_queued_ordinary_pair_is_not_sent_after_its_bar_ends(self):
        jobs = []
        with patch.object(self.trade, '_run_network',
                side_effect=lambda key, work, done, **kw: jobs.append((work, done))):
            self.h.event('N8USDT', .99)
        self.assertEqual(len(jobs), 1)
        self.h.case.now = self.h.case.bar/1000+180.084
        self.trade._publish_entry_gate()
        # Keep Signal TTL valid to isolate the ordinary-order deadline.
        self.trade.client.entry_gate['expires'] = self.h.case.now+30
        results = jobs[0][0]()
        self.assertFalse(self.h.batches)
        self.assertTrue(all(value is None and isinstance(error, EntrySendGateRejection)
                            and error.reason == 'entry_bar_ended_at_send'
                            for value, error in results.values()))

    def test_send_gate_deadline_is_strict_even_with_a_fresh_signal_snapshot(self):
        self.h.event('N8USDT', .99)
        gate = deepcopy(self.trade.client.entry_gate)
        cid = next(iter(gate['dual_entries']))
        now = self.h.case.bar/1000+180.001
        gate['expires'] = now+30
        with self.assertRaises(EntrySendGateRejection) as caught:
            check_dual_gate(gate, 'N8USDT', cid, self.h.case.bar, now=now)
        self.assertEqual(caught.exception.reason, 'entry_bar_ended_at_send')

    def test_confirmed_follow_keeps_its_independent_deadline(self):
        self.h.event('N8USDT', .99)
        gate = deepcopy(self.trade.client.entry_gate)
        cid = next(iter(gate['dual_entries']))
        now = self.h.case.bar/1000+180.001
        gate['expires'] = now+30
        gate['dual_entries'][cid].update(signal_follow=True, exit_due_epoch=now+180)
        self.assertTrue(check_dual_gate(gate, 'N8USDT', cid, self.h.case.bar, now=now))

    def test_base_only_crossing_rotates_a_healthy_group_despite_unrelated_unknown(self):
        self.r.build()
        for row in self.trade.tracked.values():
            if row['symbol'] == 'N0USDT':
                row['fate_unknown'] = True
        self.h.payload['candidate_templates'] = [r for r in self.h.payload['candidate_templates']
            if r['symbol'] != 'N8USDT' or r['strategy_leg'] == 'BASE']
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        sent = []
        def wire(method, symbol, side, qty, *, client_order_id, price, before_send, **kwargs):
            before_send()
            sent.append(client_order_id)
            return dict(symbol=symbol, clientOrderId=client_order_id, orderId='77',
                        status='NEW', executedQty='0')
        with patch.object(self.trade.client, '_broker_call', side_effect=wire):
            self.h.event('N8USDT', .99)
        rows = [r for r in self.trade.tracked.values() if r['symbol'] == 'N8USDT']
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['strategy_leg'], 'BASE')
        self.assertEqual(rows[0]['rotation_origin']['victim'], 'N7USDT')
        self.assertEqual(sent, [rows[0]['client_order_id']])

    def test_mailbox_proof_expires_at_the_same_ordinary_bar_boundary(self):
        self.trade._load_dual_signal(self.h.case.now)
        self.trade.market.update('N8USDT', '.99', int(self.h.case.now*1000))
        box = self.trade.market.entry_opportunities
        claim = box.claim(self.h.case.now)
        self.assertIsNotNone(claim)
        self.h.case.now = self.h.case.bar/1000+180.001
        quote, _ = self.trade.market.opportunity_quote(claim)
        self.assertIsNone(quote)

    def test_expired_ordinary_send_rejection_is_not_delayed_by_an_unsent_retry_timer(self):
        jobs = []
        with patch.object(self.trade, '_run_network',
                side_effect=lambda key, work, done, **kw: jobs.append((work, done))):
            self.h.event('N8USDT', .99)
        self.h.case.now = self.h.case.bar/1000+180.001
        self.trade._publish_entry_gate()
        values = jobs[0][0]()
        jobs[0][1](values, None)
        self.assertFalse(self.trade.tracked)
        self.assertFalse(self.trade._dual_unsent_pending)
        for outcome in self.trade.ledger.state['dual_entry_outcomes'].values():
            self.assertLessEqual(outcome['retry_after'], self.h.case.now)

    def test_final_batch_guard_rechecks_deadline_after_quote_work(self):
        jobs = []
        with patch.object(self.trade, '_run_network',
                side_effect=lambda key, work, done, **kw: jobs.append((work, done))):
            self.h.event('N8USDT', .99)
        self.h.case.now = self.h.case.bar/1000+179.999
        self.r.quote('N8USDT', .99)
        self.trade._publish_entry_gate()
        self.trade.client.entry_gate['expires'] = self.h.case.now+30
        original = self.trade.client._checked_entry_quote
        def quote(*args):
            detail = original(*args)
            self.h.case.now = self.h.case.bar/1000+180.001
            return detail
        with patch.object(self.trade.client, '_checked_entry_quote', side_effect=quote):
            results = jobs[0][0]()
        self.assertFalse(self.h.batches)
        self.assertTrue(all(value is None and isinstance(error, EntrySendGateRejection)
                            and error.reason == 'entry_bar_ended_at_send'
                            for value, error in results.values()), repr(results))

    def test_final_base_only_guard_rechecks_deadline_after_quote_work(self):
        self.h.payload['candidate_templates'] = [r for r in self.h.payload['candidate_templates']
                                                if r['strategy_leg'] == 'BASE']
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        jobs = []
        with patch.object(self.trade, '_run_network',
                side_effect=lambda key, work, done, **kw: jobs.append((work, done))):
            self.h.event('N8USDT', .99)
        self.assertEqual(len(jobs), 1)
        self.h.case.now = self.h.case.bar/1000+179.999
        self.r.quote('N8USDT', .99)
        self.trade._publish_entry_gate()
        self.trade.client.entry_gate['expires'] = self.h.case.now+30
        original = self.trade.client._checked_entry_quote
        def quote(*args):
            detail = original(*args)
            self.h.case.now = self.h.case.bar/1000+180.001
            return detail
        def wire(*args, before_send, **kwargs):
            before_send()
            self.fail('expired ordinary single order reached the wire')
        with patch.object(self.trade.client, '_checked_entry_quote', side_effect=quote), \
             patch.object(self.trade.client, '_broker_call', side_effect=wire):
            with self.assertRaises(EntrySendGateRejection) as caught:
                jobs[0][0]()
        self.assertEqual(caught.exception.reason, 'entry_bar_ended_at_send')

    def test_pair_preflight_logging_cannot_extend_the_send_deadline(self):
        jobs = []
        with patch.object(self.trade, '_run_network',
                side_effect=lambda key, work, done, **kw: jobs.append((work, done))):
            self.h.event('N8USDT', .99)
        self.h.case.now = self.h.case.bar/1000+179.999
        self.r.quote('N8USDT', .99)
        self.trade._publish_entry_gate()
        self.trade.client.entry_gate['expires'] = self.h.case.now+30
        def log(*args):
            self.h.case.now = self.h.case.bar/1000+180.001
        with patch.object(self.trade.client, '_log_entry_quote', side_effect=log):
            results = jobs[0][0]()
        self.assertFalse(self.h.batches)
        self.assertTrue(all(value is None and isinstance(error, EntrySendGateRejection)
                            and error.reason == 'entry_bar_ended_at_send'
                            for value, error in results.values()), repr(results))

    def test_expired_unsent_ordinary_does_not_block_a_confirmed_unexpired_follow(self):
        jobs = []
        with patch.object(self.trade, '_run_network',
                side_effect=lambda key, work, done, **kw: jobs.append((work, done))):
            self.h.event('N8USDT', .99)
        old_bar = self.h.case.bar
        self.h.case.now = old_bar/1000+180.001
        self.trade._publish_entry_gate()
        jobs[0][1](jobs[0][0](), None)
        self.assertFalse(self.trade.tracked)
        self.h.payload.update(bar_open_ms=old_bar+cfg.BAR_MS, candidate_templates=[],
            generated_at_epoch=self.h.case.now, expires_at_epoch=self.h.case.now+30,
            target_positions=[dict(symbol='N8USDT', strategy_leg='NEW', entry_bar_open_ms=old_bar,
                order_bar_open_ms=old_bar, position_id='model:confirmed-new',
                plan_key=f'N8USDT:{old_bar}:NEW', quantity=50., entry_price=1., limit_price=1.,
                exit_due_epoch=old_bar/1000+1080)])
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        self.r.quote('N8USDT', .99)
        sent = []
        def wire(method, symbol, side, qty, *, client_order_id, price, before_send, **kwargs):
            before_send()
            before_send.wire_sent()
            result = dict(symbol=symbol, clientOrderId=client_order_id, orderId='77',
                          status='NEW', executedQty='0', origQty=qty)
            self.h.orders[client_order_id] = result
            sent.append(client_order_id)
            return result
        with patch.object(self.trade.client, '_broker_call', side_effect=wire):
            self.trade.step(now=self.h.case.now)
        self.assertEqual(len(sent), 1)
        self.assertTrue(self.trade.tracked[sent[0]]['signal_follow'])
        self.assertEqual(self.trade.tracked[sent[0]]['order_bar_open_ms'], old_bar)

    def test_reservation_snapshot_preserves_exact_ack_and_cancel_blockers(self):
        self.r.build()
        cid, row = next(iter(self.trade.tracked.items()))
        row.update(fate_unknown=True, cancel_requested=True, cancel_reason='test_pending')
        candidate = self.trade._dual_templates['N8USDT']['BASE']
        self.trade.dual_book.last_entry_check = dict(ok=False, reason='pending_groups_full')
        snapshot = self.trade.dual_book.rejection_snapshot(candidate, prices=self.trade._dual_prices())
        frozen = next(r for r in snapshot['occupied_legs'] if r['client_order_id'] == cid)
        row['fate_unknown'] = False
        self.assertTrue(frozen['fate_unknown'])
        self.assertTrue(frozen['entry_ack_observed'])
        self.assertTrue(frozen['cancel_requested'])
        self.assertEqual(frozen['cancel_reason'], 'test_pending')
        self.assertFalse(frozen['rotation_retiring'])

    def test_blocker_display_is_bounded_to_eight_groups(self):
        text = rotation_blocker_text(dict(blocked_groups={f'X{i}': 'ack_pending' for i in range(20)}))
        self.assertEqual(text.count('未确认接单'), 8)
        self.assertNotIn('X8:', text)


if __name__ == '__main__':
    unittest.main()
