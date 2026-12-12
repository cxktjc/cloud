"""Real ingress + bounded mailbox + mock exchange, including a full quote queue."""
from copy import deepcopy
from dataclasses import replace
import unittest
from unittest.mock import patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.submit_errors import EntrySendGateRejection, EntryQuoteUnavailable


class EntryOpportunityTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade, self.market = self.h.trade, self.h.trade.market
        self.h.publish(symbols=tuple(f'N{i}USDT' for i in range(9)))
        self.trade._load_dual_signal(self.h.case.now)
        self.box = self.market.entry_opportunities

    def put(self, symbol='N8USDT', price=1.018):
        return self.market.update(symbol, str(price), int(self.h.case.now*1000))

    def book(self, price, update_id):
        return self.market.update_book('N8USDT', str(price), '2', int(self.h.case.now*1000), update_id)

    def service(self):
        return self.trade._service_entry_opportunities(limit=8, budget_seconds=.1)

    def fill_queue(self):
        self.market.events.maxsize = 2
        self.market.events.watch('N0USDT', True)
        self.put('N0USDT', 1.3)
        self.put('N0USDT', 1.31)
        self.assertEqual(self.market.events.qsize(), 2)

    def test_full_queue_retains_near_then_rebound_and_sends_original_pair(self):
        self.fill_queue()
        unfinished = self.market.events.unfinished_tasks
        self.put()
        self.put(price=1.08)
        self.assertEqual(self.market.events.qsize(), 2)
        self.assertEqual(self.market.events.unfinished_tasks, unfinished)
        self.assertEqual(self.market.send_quote('N8USDT')['tick'], 1.08)
        self.assertEqual(self.service(), 1)
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual({w['price'] for w in self.h.batches[0]}, {'1', '0.995'})
        self.assertEqual(self.market.latest_ingress['N8USDT'].price, '1.08')
        for row in self.trade.tracked.values():
            self.assertEqual(row['entry_tick'], 1.018)
            self.assertIn('entry_opportunity_evidence', row)
        self.assertFalse(self.box.pending_hint)
        self.service()
        self.assertEqual(len(self.h.batches), 1)

    def test_true_touch_survives_full_queue_without_replacing_latest_price(self):
        self.fill_queue()
        self.put(price=.99)
        self.put(price=1.08)
        self.service()
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(self.market.send_quote('N8USDT')['tick'], 1.08)
        for cid in self.trade.tracked:
            self.assertEqual(self.trade.session_entries.timings.order(cid)['entry_send_check'], 'touch_preserved')

    def test_same_group_opportunity_queued_before_another_symbol_overflows_is_retained(self):
        self.market.events.maxsize = 2
        self.put(price=1.018)
        self.put('N0USDT', 1.3)
        self.put('N1USDT', 1.3)  # invalidates old owner epoch, not the socket
        self.assertEqual(self.market.send_quote('N8USDT')['tick'], 1.018)
        self.service()
        self.assertEqual(len(self.h.batches), 1)

    def test_book_only_touch_overflow_survives_rebound(self):
        self.market.book.group_connected(1)
        self.market.events.get_nowait()
        self.market.events.task_done()
        for cache in (self.market.latest_ingress, self.market.processed, self.market.committed):
            cache.pop('N8USDT', None)
        self.fill_queue()
        self.book(.99, 1)
        self.book(1.08, 2)
        self.service()
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(self.market.send_quote('N8USDT')['bid0'], 1.08)

    def test_book_update_ids_do_not_restart_after_local_queue_overflow(self):
        self.market.book.group_connected(1)
        self.market.events.get_nowait()
        self.market.events.task_done()
        self.fill_queue()
        self.book(1.017, 5)
        before = self.market.book.counts['received']
        self.assertFalse(self.book(.99, 5))
        self.assertFalse(self.book(.99, 4))
        self.assertEqual(self.market.book.counts['received'], before)
        self.assertEqual(self.market.book.latest_ingress['N8USDT'].price, '1.017')

    def test_pressure_does_not_restore_quotes_from_a_previously_failed_socket(self):
        self.put(price=1.08)
        self.market.group_failed(1, 'old disconnected socket')
        self.market.group_connected(1)
        while not self.market.events.empty():
            self.market.events.get_nowait()
            self.market.events.task_done()
        self.fill_queue()
        self.put('N1USDT', 1.3)  # first local pressure bump on the new socket
        self.assertIsNone(self.market.send_quote('N8USDT')['tick'])

    def test_manual_generation_revocation_cannot_use_saved_source_evidence(self):
        self.put(price=.99)
        claim = self.box.claim(self.h.case.now)
        quote, _ = self.market.opportunity_quote(claim)
        with self.market._lock:
            self.market.generation[1] += 1
        self.assertFalse(self.market.opportunity_evidence_valid(quote['opportunity_evidence']))

    def test_owner_service_does_not_need_space_for_a_notification_ticket(self):
        self.fill_queue()
        self.put(price=.99)
        count = self.trade._service_pending_quotes(limit=1, budget_seconds=.1)
        self.assertEqual(count, 1)
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(self.market.events.qsize(), 2)

    def test_later_touch_cannot_be_erased_by_finishing_an_older_claim(self):
        self.put()
        first = self.box.claim(self.h.case.now)
        self.put(price=.99)
        self.box.finish(first)
        second = self.box.claim(self.h.case.now)
        self.assertIsNotNone(second)
        quote, _ = self.market.opportunity_quote(second)
        self.assertEqual(quote['selected'], .99)
        self.assertTrue(quote['opportunity_evidence']['kind'].startswith('touch'))

    def test_duplicates_and_repeated_deferrals_do_not_grow_records_or_heap(self):
        self.put()
        for _ in range(1000):
            self.put()
        self.assertEqual(self.box.pending_hint, 1)
        self.assertLessEqual(len(self.box._records['N8USDT']['proofs']), 4)
        for i in range(1500):
            self.box.defer_symbol('N8USDT', self.h.case.now+1+i*.001)
        self.assertLessEqual(len(self.box._heap), 34)

    def test_disconnect_and_reconnect_invalidate_historical_socket_authority(self):
        self.put()
        claim = self.box.claim(self.h.case.now)
        quote, _ = self.market.opportunity_quote(claim)
        self.market.group_failed(1, 'real socket disconnect')
        self.assertFalse(self.box.pending_hint)
        self.assertFalse(self.market.opportunity_evidence_valid(quote['opportunity_evidence']))
        self.market.group_connected(1)
        self.service()
        self.assertFalse(self.h.batches)

    def test_live_book_proof_survives_loss_of_trade_socket(self):
        self.market.book.group_connected(1)
        self.market.events.get_nowait()
        self.market.events.task_done()
        self.put()
        self.book(1.017, 1)
        self.book(1.08, 2)
        self.market.group_failed(1, 'tick socket failed')
        self.service()
        self.assertEqual(len(self.h.batches), 1)
        self.assertTrue(all(r['entry_opportunity_evidence']['source'] == 'bid0'
                            for r in self.trade.tracked.values()))

    def test_unsubscribe_and_resubscribe_do_not_reuse_old_evidence(self):
        self.put()
        claim = self.box.claim(self.h.case.now)
        quote, _ = self.market.opportunity_quote(claim)
        self.market.set_signal_subscriptions(set())
        self.assertFalse(self.box.pending_hint)
        self.market.set_signal_subscriptions({'N8USDT'})
        self.assertFalse(self.market.opportunity_evidence_valid(quote['opportunity_evidence']))
        self.put(price=1.017)
        self.service()
        self.assertEqual(len(self.h.batches), 1)

    def test_old_bar_session_withdrawal_and_repricing_clear_exact_records(self):
        for change in ('bar', 'session', 'withdraw', 'price'):
            with self.subTest(change=change):
                self.h.publish(symbols=('N8USDT',))
                self.trade._load_dual_signal(self.h.case.now)
                self.put()
                claim = self.box.claim(self.h.case.now)
                payload = deepcopy(self.h.payload)
                if change == 'withdraw':
                    payload['candidate_templates'] = []
                elif change == 'session':
                    payload['signal_session_id'] = 'new-session'
                elif change == 'price':
                    payload['candidate_templates'][0]['limit_price'] = .8
                else:
                    for row in payload['candidate_templates']:
                        row['order_bar_open_ms'] += cfg.BAR_MS
                        row['plan_key'] += ':new'
                atomic_write_json(cfg.DESIRED_FILE, payload)
                self.trade._load_dual_signal(self.h.case.now)
                self.box.finish(claim)
                self.assertFalse(self.box.pending_hint)
        self.assertFalse(self.h.batches)

    def test_expired_claim_does_not_submit(self):
        self.put(price=.99)
        self.h.case.now = (self.h.case.bar+cfg.BAR_MS+cfg.ENTRY_BAR_ADMISSION_GRACE_MS)/1000+.001
        self.service()
        self.assertFalse(self.h.batches)
        self.assertFalse(self.box.pending_hint)

    def test_signal_guard_pauses_without_registration_or_busy_loop(self):
        self.put()
        before = self.trade.ledger.state.get('entry_submission_sequence', 0)
        with patch.object(self.trade.client, 'entry_signal_guard', return_value=False):
            self.service()
        self.assertEqual(self.trade.ledger.state.get('entry_submission_sequence', 0), before)
        self.assertGreater(self.box.next_due(), self.h.case.now)

    def test_fresh_signal_publication_clears_a_previous_global_guard_pause(self):
        self.put()
        with patch.object(self.trade.client, 'entry_signal_guard', return_value=False):
            self.service()
        self.assertGreater(self.box.next_due(), self.h.case.now)
        self.box.publish(deepcopy(self.trade._dual_templates), 'dual-test', True)
        self.assertLessEqual(self.box.next_due(), self.h.case.now)
        self.service()
        self.assertEqual(len(self.h.batches), 1)

    def test_owner_release_clears_pause_without_erasing_unowned_opportunities(self):
        self.put()
        self.box.sync_owners({'other-key': 'pending'})
        self.box.pause(self.h.case.now+1)
        self.box.sync_owners({})
        self.assertLessEqual(self.box.next_due(), self.h.case.now)
        self.service()
        self.assertEqual(len(self.h.batches), 1)

    def test_local_rejection_keeps_original_evidence_until_bounded_retry(self):
        self.put()
        self.put(price=1.08)
        # Owner guard succeeds; fail only after exact durable registration.
        with patch.object(self.trade.client, '_check_entry_market',
                side_effect=EntrySendGateRejection('entry_signal_not_ready')):
            self.service()
        self.assertFalse(self.h.batches)
        outcomes = self.trade.ledger.state['dual_entry_outcomes']
        self.assertEqual(len(outcomes), 2)
        self.assertTrue(all(r.get('local_unsent_retry') for r in outcomes.values()))
        old_cids = {r['cid'] for r in outcomes.values()}
        self.assertTrue(self.box.pending_hint)
        self.assertGreater(self.box.next_due(), self.h.case.now)
        self.h.case.now += .3
        self.service()
        self.assertEqual(len(self.h.batches), 1)
        self.assertTrue(old_cids.isdisjoint(self.trade.tracked))
        self.assertTrue(all(r['entry_tick'] == 1.018 for r in self.trade.tracked.values()))

    def test_disconnect_after_registration_is_rechecked_immediately_before_wire(self):
        self.put(price=.99)
        self.put(price=1.08)
        jobs = []
        def hold(key, work, done, **kwargs):
            if key[0] in {'entry', 'entry_batch'}:
                jobs.append((work, done))
        with patch.object(self.trade, '_run_network', side_effect=hold):
            self.service()
        self.assertEqual(len(jobs), 1)
        self.assertEqual(len(self.trade.tracked), 2)
        self.trade._publish_entry_gate()
        # Another valid source is not permission to revive failed tick proof.
        self.market.book.group_connected(1)
        self.book(1.08, 1)
        self.market.group_failed(1, 'disconnect while durability completes')
        result = jobs[0][0]()
        self.assertTrue(all(isinstance(error, EntryQuoteUnavailable) for _, error in result.values()), result)
        self.assertFalse(self.h.batches)
        jobs[0][1](result, None)
        self.assertFalse(self.trade.tracked)

    def test_base_only_245_range_is_captured_before_a_full_queue(self):
        self.h.payload['candidate_templates'] = [r for r in self.h.payload['candidate_templates']
            if r['symbol'] == 'N8USDT' and r['strategy_leg'] == 'BASE']
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        self.trade._load_dual_signal(self.h.case.now)
        # N0 unsubscribed by the policy; fill with inert wake tickets instead.
        self.market.events.maxsize = 2
        self.market.events.put_nowait(None)
        self.market.events.put_nowait(None)
        self.put(price=.995*1.0245)
        self.put(price=.995*1.08)
        sent = []
        def wire(method, symbol, side, qty, *, client_order_id, price, before_send, **kwargs):
            before_send()
            sent.append((price, qty))
            return dict(symbol=symbol, clientOrderId=client_order_id, orderId='77', status='NEW', executedQty='0')
        with patch.object(self.trade.client, '_broker_call', side_effect=wire):
            self.service()
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0][0], '0.995')
        self.assertEqual(len(self.trade.tracked), 1)

    def test_cached_or_prepublication_frames_cannot_create_a_new_bar_opportunity(self):
        self.put(price=1.08)
        old = self.market.latest_ingress['N8USDT']
        self.assertFalse(self.box.offer(replace(old, price='.99', price_value=.99,
            received_ns=self.box.policies['N8USDT'].cutoff_ns-1), self.market.source_epochs[1]))
        self.assertFalse(self.box.pending_hint)
        self.service()
        self.assertFalse(self.h.batches)

    def test_far_and_invalid_prices_are_not_opportunities(self):
        for price in (1.2, 1.0246):
            self.put(price=price)
        self.market.update('N8USDT', '.99', int(self.h.case.now*1000), valid=False)
        self.assertFalse(self.box.pending_hint)
        self.service()
        self.assertFalse(self.h.batches)

    def test_rotation_only_proofs_below_rotation_floor_respect_claim_limit(self):
        for i in range(5):
            symbol = f'N{i}USDT'
            # Isolate the rotation-only route even with wider default vacancy pricing.
            self.box.policies[symbol] = replace(self.box.policies[symbol], ordinary=1.0185)
            self.put(symbol, 1.02)
        with patch.object(self.trade, '_admit_symbol', side_effect=AssertionError('no eligible admission route')):
            self.assertEqual(self.trade._service_entry_opportunities(limit=1, budget_seconds=.1), 1)
        self.assertEqual(self.box.pending_hint, 4)

    def test_three_feed_mailbox_keeps_other_sources_after_relay_failure(self):
        from tests.test_entry_wake_regressions import hybrid
        market = hybrid(self.market.symbols, self.market.output)
        self.market = self.trade.market = market
        self.trade._dual_subscription_sources = None
        self.trade._load_dual_signal(self.h.case.now)
        self.box = market.entry_opportunities
        for feed in market.quote_feeds:
            feed.group_connected(1)
        # Real relay framing is tested separately; exercise the shared caches
        # and source epochs here without opening any network socket.
        market.update('N8USDT', '1.018', int(self.h.case.now*1000))
        market.update_book('N8USDT', '1.017', '2', int(self.h.case.now*1000), 1)
        market.update_direct_book('N8USDT', '1.016', '2', int(self.h.case.now*1000), 1)
        self.assertEqual({p[0].source for p in self.box._records['N8USDT']['proofs'].values()},
                         {'tick', 'bid0', 'bookTicker'})
        market.book.group_failed(1, 'relay disconnected')
        self.service()
        self.assertEqual(len(self.h.batches), 1)
        self.assertTrue(all(r['entry_opportunity_evidence']['source'] == 'bookTicker'
                            for r in self.trade.tracked.values()))

    def test_full_book_replacement_uses_live_qualifying_price_and_saved_rotation_ceiling(self):
        for i in range(8):
            self.h.event(f'N{i}USDT', 1.018)
        self.put(price=.99)
        self.put(price=1.001)
        self.service()
        self.assertEqual(len(self.h.batches), 9)
        rows = [r for r in self.trade.tracked.values() if r['symbol'] == 'N8USDT']
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(r['entry_admission_mode'] == 'distance_rotation' for r in rows))
        self.assertTrue(all('entry_opportunity_evidence' not in r for r in rows))
        self.assertTrue(all(r['entry_tick'] == 1.001 for r in rows))

    def test_unknown_result_and_repeated_fresh_touches_never_resubmit(self):
        self.trade.client._post_batch_orders.side_effect = TimeoutError('lost ACK')
        self.put(price=.99)
        self.service()
        self.assertTrue(all(r.get('fate_unknown') for r in self.trade.tracked.values()))
        for _ in range(10):
            self.put(price=.98)
            self.service()
        self.assertEqual(self.trade.client._post_batch_orders.call_count, 1)
        self.assertFalse(self.box.pending_hint)

    def test_terminal_plan_is_not_recaptured_or_recomputed_on_every_quote(self):
        self.put()
        self.service()
        for cid in list(self.trade.tracked):
            self.trade._entry_result(cid, dict(self.h.orders[cid], status='CANCELED'))
        before = self.box.captured, self.box.claimed
        for _ in range(25):
            self.put(price=.99)
            self.service()
        self.assertEqual((self.box.captured, self.box.claimed), before)
        self.assertFalse(self.box.pending_hint)
        self.assertEqual(len(self.h.batches), 1)

    def test_publication_restores_only_current_terminal_keys_not_all_old_history(self):
        key = self.trade._dual_templates['N8USDT']['NEW']['plan_key']
        self.trade.ledger.state['dual_entry_outcomes'][key] = dict(status='REJECTED', retry=False)
        self.trade.ledger.state['dual_entry_outcomes']['old-plan'] = dict(status='REJECTED', retry=False)
        self.box._publication = None
        self.trade._load_dual_signal(self.h.case.now)
        self.put(price=.99)
        self.assertFalse(self.box.pending_hint)
        self.assertEqual(self.box._terminal_keys, {key})

    def test_real_four_position_limit_blocks_saved_opportunity(self):
        self.h.event('N0USDT', 1.018)
        self.h.event('N1USDT', 1.018)
        for cid in list(self.trade.tracked):
            row = self.trade.tracked[cid]
            self.trade._entry_result(cid, dict(self.h.orders[cid], status='FILLED',
                executedQty=str(row['qty']), avgPrice=str(row['submitted_limit_price'])))
        self.assertEqual(len(self.trade.positions), 4)
        self.put(price=.99)
        self.service()
        self.assertEqual(len(self.h.batches), 2)
        self.assertEqual(self.box.pending_hint, 1)

    def test_full_book_cannot_replace_from_a_historical_touch_after_rebound(self):
        for i in range(8):
            self.h.event(f'N{i}USDT', 1.018)
        self.put(price=.99)
        self.put(price=1.08)
        self.service()
        self.assertEqual(len(self.h.batches), 8)
        self.assertIsNone(self.trade.ledger.state.get('dual_pending_rotation'))
        self.assertFalse(any(r.get('rotation_retiring') for r in self.trade.tracked.values()))

    def test_latest_prices_not_historical_touch_control_filled_exposure(self):
        self.put(price=.99)
        self.put(price=1.08)
        seen = []
        original = self.trade.dual_book.check_entry
        def check(*args, **kwargs):
            seen.append(kwargs['prices']['N8USDT'])
            return original(*args, **kwargs)
        with patch.object(self.trade.dual_book, 'check_entry', side_effect=check):
            self.service()
        self.assertTrue(seen)
        self.assertTrue(all(p == 1.08 for p in seen))

    def test_existing_position_can_be_valued_from_live_ingress_during_queue_pressure(self):
        self.h.event('N0USDT', 1.018)
        self.h.fill('NEW')
        self.assertEqual(len(self.trade.positions), 1)
        self.fill_queue()
        self.put(price=.99)
        self.put(price=1.08)
        self.service()
        self.assertEqual(len(self.h.batches), 2, self.trade.client.entry_gate)

    def test_all_latest_quotes_invalid_cannot_use_historical_source(self):
        self.put(price=.99)
        with self.market._lock:
            self.market.latest_ingress['N8USDT'] = replace(self.market.latest_ingress['N8USDT'], valid=False)
        self.service()
        self.assertFalse(self.h.batches)


if __name__ == '__main__':
    unittest.main()
