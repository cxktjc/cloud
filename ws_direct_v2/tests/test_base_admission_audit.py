"""Admission prices, BASE expiry and recovery before resuming a rotation."""
import unittest
import json
from unittest.mock import patch

from tests import test_dual_rotation as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.dual_diagnostics import pair_diagnostics
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.terminal import TradeTerminalView


class BaseAdmissionAuditTests(unittest.TestCase):
    def setUp(self):
        self.r = fixtures.DualRotationTests('test_full_eight_groups_send_new_batch_before_any_cancel_ack')
        self.r.setUp()
        self.addCleanup(self.r.doCleanups)
        self.h, self.trade = self.r.h, self.r.trade

    def base_only(self):
        self.h.payload['candidate_templates'] = [r for r in self.h.payload['candidate_templates']
            if r['symbol'] != 'N8USDT' or r['strategy_leg'] == 'BASE']
        plan = next(r for r in self.h.payload['candidate_templates'] if r['symbol'] == 'N8USDT')
        plan['limit_price'] = .0332613
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        metadata = json.loads(cfg.EXCHANGE_INFO_CACHE_FILE.read_text(encoding='utf-8'))
        metadata['symbols']['N8USDT']['tick'] = '.00001'
        atomic_write_json(cfg.EXCHANGE_INFO_CACHE_FILE, metadata)
        self.trade.client.publish_metadata_snapshot(metadata, 'base-admission-audit-precision')
        return plan

    def test_seven_groups_reject_three_percent_but_accept_base_vacancy_at_237(self):
        self.r.build(7)
        plan = self.base_only()
        self.h.event('N8USDT', .03427)
        self.assertFalse(any(r['symbol'] == 'N8USDT' for r in self.trade.tracked.values()))
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 7)
        self.assertGreater(.03427/plan['limit_price']-1, .0245)
        sent = []
        def wire(method, symbol, side, qty, *, client_order_id, price, before_send, **kwargs):
            before_send()
            sent.append(client_order_id)
            return dict(symbol=symbol, clientOrderId=client_order_id, orderId='77',
                        status='NEW', executedQty='0', origQty=qty)
        with patch.object(self.trade.client, '_broker_call', side_effect=wire):
            self.h.event('N8USDT', .03405)
        self.assertEqual(len(sent), 1)
        row = self.trade.tracked[sent[0]]
        self.assertEqual(row['entry_admission_mode'], 'ordinary_vacancy')
        self.assertEqual(row['limit_price'], plan['limit_price'])
        self.assertAlmostEqual(float(row['prepared_price_text']), .03326)
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 8)

    def resumed_pair(self, *, partially_marked, mailbox=False):
        pending = self.r.reserve()
        for i, victim in enumerate(pending['victims']):
            if partially_marked and i == 0:
                continue
            row = self.trade.tracked[victim['client_order_id']]
            for key in ('rotation_retiring', 'cancel_requested', 'cancel_reason',
                        'cancel_not_before_epoch', 'cancel_urgent_reason'):
                row.pop(key, None)
        self.trade.ledger.save()
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 8)
        sizes = []
        original = self.trade.client.place_dual_limit_pair
        def pair(requests):
            sizes.append(len(self.trade.dual_book.pending_groups()))
            return original(requests)
        with patch.object(self.trade.client, 'place_dual_limit_pair', side_effect=pair):
            if mailbox:
                self.trade.market.update('N8USDT', '1.015', int(self.h.case.now*1000))
                self.trade._service_entry_opportunities(limit=8, budget_seconds=.1)
            else:
                self.h.event('N8USDT', 1.015)
        self.assertEqual(sizes, [8], 'recovery must not register a ninth effective group then reject its send')
        self.assertEqual(len(self.h.batches), 9)
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 8)
        self.assertTrue(all(self.trade.tracked[v['client_order_id']]['cancel_requested']
                            for v in pending['victims']))
        self.trade.client.cancel.assert_not_called()  # Original 15-second ACK ages still apply.

    def test_unmarked_reservation_recovers_before_ws_admission_not_after_rejection(self):
        self.resumed_pair(partially_marked=False)

    def test_partly_marked_pair_cannot_create_a_ninth_group_on_ws_admission(self):
        self.resumed_pair(partially_marked=True)

    def test_mailbox_recovers_reserved_victim_before_registering_replacement(self):
        self.resumed_pair(partially_marked=False, mailbox=True)

    def test_restart_first_ws_quote_recovers_reservation_without_a_failed_pair(self):
        pending = self.r.reserve()
        for victim in pending['victims']:
            row = self.trade.tracked[victim['client_order_id']]
            row.pop('rotation_retiring', None)
            row.pop('cancel_requested', None)
        self.trade.ledger.save()
        restored = DualTrade(enabled=False, nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        restored.market = self.trade.market
        restored._stream_health = self.trade._stream_health
        restored.client.enabled, restored.client.dry_run = True, False
        restored.client._post_batch_orders = self.trade.client._post_batch_orders
        self.h.trade = self.r.trade = self.trade = restored
        self.h.event('N8USDT', 1.015)
        self.assertEqual(len(self.h.batches), 9)
        self.assertEqual(len(restored.dual_book.pending_groups()), 8)
        self.assertFalse(restored.ledger.state['dual_entry_outcomes'])

    def test_failure_to_release_a_group_cannot_borrow_the_rotation_preflight_bypass(self):
        pending = self.r.reserve()
        for victim in pending['victims']:
            row = self.trade.tracked[victim['client_order_id']]
            row.pop('rotation_retiring', None)
            row.pop('cancel_requested', None)
        original = set(self.trade.tracked)
        with patch.object(self.trade, '_resume_dual_rotation_cancels'):
            self.h.event('N8USDT', 1.015)
        self.assertEqual(set(self.trade.tracked), original)
        self.assertEqual(len(self.h.batches), 8)
        self.assertEqual(self.trade._dual_rotation_last['reason'], 'rotation_slot_unavailable')

    def test_recovery_cancel_fill_revokes_the_old_reservation_before_admission(self):
        pending = self.r.reserve()
        self.h.case.now += 15
        for victim in pending['victims']:
            row = self.trade.tracked[victim['client_order_id']]
            row.pop('rotation_retiring', None)
            row.pop('cancel_requested', None)
        cid = pending['victims'][0]['client_order_id']
        original = self.trade.client.cancel
        def fill(**kwargs):
            if kwargs['client_order_id'] == cid:
                return dict(self.h.orders[cid], status='CANCELED', executedQty='1', avgPrice='1')
            return original(**kwargs)
        with patch.object(self.trade.client, 'cancel', side_effect=fill):
            self.h.event('N8USDT', 1.015)
        self.assertEqual(len(self.h.batches), 8)
        self.assertIsNone(self.r.pending())
        self.assertEqual(self.trade.positions[cid]['quantity'], 1.)

    def test_fully_marked_reservation_does_not_repeat_recovery_work_on_quote_comparison(self):
        pending = self.r.reserve()
        self.r.quote('N8USDT', 1.018)
        with patch.object(self.trade, '_resume_dual_rotation_cancels') as resume:
            self.trade._dual_admission_ceiling('N8USDT', self.trade._dual_templates['N8USDT'],
                self.trade.market.admission_quote('N8USDT'), self.trade._dual_prices(), self.h.case.now)
        resume.assert_not_called()
        self.assertEqual(self.r.pending()['victims'], pending['victims'])

    def test_first_distance_failure_saves_the_actual_base_ceiling_once(self):
        plan = self.base_only()
        with patch.object(self.trade.market.quote_history, 'snapshot',
                          wraps=self.trade.market.quote_history.snapshot) as history:
            self.h.event('N8USDT', .03427)
            self.trade._record_dual_admission_failure('N8USDT', 'dual_admission_distance_rejected',
                                                     dict(selected=.035))
            self.assertEqual(history.call_count, 1)
        entry = dict(symbol='N8USDT', strategy_leg='BASE', entry_bar_open_ms=self.h.case.bar,
                     position_id='', signal_session_id='dual-test')
        detail = self.trade.session_entries.timings.attempts_for(entry)['last_skip_detail']
        self.assertAlmostEqual(detail['admission_anchor_gap'], .03427/plan['limit_price']-1)
        self.assertEqual(detail['admission_anchor_leg'], 'BASE')
        self.assertEqual(detail['ordinary_gap_ceiling'], .0245)
        self.assertFalse(detail['ordinary_distance_passed'])
        self.assertEqual(detail['rotation']['reason'], 'above_admission_range')

    def test_base_237_distance_is_not_presented_as_outside_the_new_185_gate(self):
        self.base_only()
        payload, status = self.trade._load_dual_signal(self.h.case.now)
        self.r.quote('N8USDT', .03405)
        data = pair_diagnostics(self.trade, payload, status, now=self.h.case.now, prices={'N8USDT': .03405}, limit=20)
        row = next(r for r in data['rows'] if r['symbol'] == 'N8USDT')
        self.assertIn('当前检查通过', row['legs']['BASE']['reason'])
        self.assertNotIn('1.85%', row['legs']['BASE']['reason'])

    def test_expired_base_model_position_is_not_treated_as_an_executable_follow(self):
        plan = self.base_only()
        self.h.case.now = self.h.case.bar/1000+180.1
        self.h.payload.update(candidate_templates=[], generated_at_epoch=self.h.case.now,
            expires_at_epoch=self.h.case.now+30,
            target_positions=[dict(plan, position_id='model:base', quantity=50.,
                                   exit_due_ms=self.h.case.bar+cfg.BAR_MS)])
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        self.trade.step(now=self.h.case.now)
        fields = json.loads(cfg.EXECUTION_FEEDBACK_FILE.read_text(encoding='utf-8'))
        text = TradeTerminalView()._format(fields)
        self.assertIn('[signal仍持仓]', text)
        self.assertIn('已到原策略退出期限', text)
        self.assertIn('不补挂已过期的腿', text)
        self.assertFalse(self.trade.tracked)
        self.assertFalse(self.trade._dual_follow_targets)


if __name__ == '__main__':
    unittest.main()
