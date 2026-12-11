"""Terminal entry facts survive bar cleanup without retaining all order rows."""
import unittest
from unittest.mock import patch
from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json

from v9711_live.execution.entry_timing import EntryTimings
from v9711_live.execution.session_entries import SessionEntryStats
from v9711_live.execution.entry_diagnostics import unfilled_diagnosis


class EvidenceRetentionTests(unittest.TestCase):
    def entry(self, *, symbol='AWEUSDT', bar=180000, session='session', leg='BASE', pid=''):
        return dict(symbol=symbol, entry_bar_open_ms=bar, signal_session_id=session,
                    strategy_leg=leg, position_id=pid)

    def register(self, timings, cid, *, bar=180000, session='session', leg='BASE',
                 following=False, sent=True, status='CANCELED', pid='', error=False):
        seq = timings._evidence_sequence + 1
        timings.register('AWEUSDT', cid, dict(order_bar_open_ms=bar, strategy_leg=leg,
            signal_follow=following, position_id=pid, limit_price=.0392171), session_id=session)
        timings.mark_at(cid, 'registered', seq*1000000, float(seq))
        if sent:
            timings.mark_at(cid, 'send', seq*1000000+1000, seq+.001)
        fields = dict(status=status, executed_qty=0., order_id='order-'+cid if sent else '')
        if error:
            fields.update(submit_error_category='local_not_sent', submit_error_reason='quote_gate',
                          submit_error_code=-1021, submit_error='test rejection')
        timings.outcome(cid, **fields)

    def model(self, stats, *, active=True, revision=1, now=361.):
        entry = dict(self.entry(), quantity=128., entry_available_ms=360000,
                     exit_due_ms=360000, exit_available_ms=540000)
        stats.observe_signal(dict(signal_ready=True, signal_session_id='session', signal_revision=revision,
            target_positions=[entry] if active else [],
            portfolio={} if active else {'recent_trades': [entry]}), status='valid', now=now)

    def test_active_model_leg_keeps_sent_terminal_facts_after_order_is_removed(self):
        stats = SessionEntryStats(started_at=0.)
        stats.leg_aware = True
        self.register(stats.timings, 'base')
        self.model(stats)
        stats.observe_owned_state({}, {})
        stats.prune_before_bar(360000)
        self.assertEqual(stats.timings.prune_before_bar(360000), 1)
        self.assertEqual(stats.timings.order('base'), {})
        result = stats.snapshot()['recent_unfilled_entries'][0]
        self.assertTrue(result['signal_active'])
        self.assertEqual(result['unfilled_reason'], 'ended_unfilled')
        self.assertEqual((result['order_attempts']['registered'], result['order_attempts']['sent']), (1, 1))
        self.model(stats, active=False, revision=2, now=541.)
        stats.prune_before_bar(540000)
        archived = stats.snapshot()['recent_unfilled_entries'][0]
        self.assertFalse(archived['signal_active'])
        self.assertEqual(archived['order_attempts']['ordinary']['latest_id'], 'base')
        with patch.object(stats, '_detail', side_effect=AssertionError('frozen detail recalculated')):
            self.assertIs(stats.snapshot()['recent_unfilled_entries'][0], archived)

    def test_signal_confirmation_can_arrive_after_timing_cleanup(self):
        stats = SessionEntryStats(started_at=0.)
        stats.leg_aware = True
        self.register(stats.timings, 'late-model')
        stats.timings.prune_before_bar(360000)
        self.model(stats, active=False, now=541.)
        result = stats.snapshot()['recent_unfilled_entries'][0]
        self.assertEqual(result['order_attempts']['sent'], 1)
        self.assertEqual(result['first_order_timing']['client_order_id'], 'late-model')

    def test_late_real_fill_still_corrects_frozen_miss(self):
        stats = SessionEntryStats(started_at=0.)
        stats.leg_aware = True
        self.register(stats.timings, 'late-fill')
        stats.timings.prune_before_bar(360000)
        self.model(stats, active=False, now=541.)
        stats.prune_before_bar(540000)
        stats.observe_fill('AWEUSDT', dict(client_order_id='late-fill', strategy_leg='BASE',
                                         order_bar_open_ms=180000), quantity=1.)
        result = stats.snapshot()
        self.assertEqual((result['trade_filled_entries'], result['unfilled_entries']), (1, 0))
        self.assertEqual(result['recent_unfilled_entries'], [])

    def test_first_send_and_latencies_are_preserved(self):
        timings = EntryTimings()
        self.register(timings, 'sent')
        timings.mark_at('sent', 'received', 500000, .5)
        before = timings.first_for(self.entry())
        timings.prune_before_bar(360000)
        self.assertEqual(timings.first_for(self.entry()), before)
        self.assertEqual(timings.summary()['samples'], 0)

    def test_explicit_rejection_survives_cleanup_and_error_ring(self):
        timings = EntryTimings()
        self.register(timings, 'rejected', sent=False, status='SUBMIT_REJECTED', error=True)
        timings.prune_before_bar(360000)
        result = timings.attempts_for(self.entry())
        self.assertEqual((result['registered'], result['sent']), (1, 0))
        self.assertEqual(result['last_error']['submit_error_code'], -1021)
        self.assertEqual(unfilled_diagnosis(result), 'local_not_sent')
        self.assertEqual(timings.recent_errors()[0]['current_status'], 'SUBMIT_REJECTED')

    def test_ordinary_and_later_follow_attempt_merge_without_double_count(self):
        timings = EntryTimings()
        self.register(timings, 'ordinary')
        timings.prune_before_bar(360000)
        self.register(timings, 'follow', following=True, status='NEW')
        result = timings.attempts_for(self.entry())
        self.assertEqual((result['registered'], result['sent']), (2, 2))
        self.assertEqual(result['ordinary']['registered'], 1)
        self.assertEqual(result['follow']['registered'], 1)
        self.assertEqual(result['latest']['client_order_id'], 'follow')
        timings.prune_before_bar(540000)
        self.assertEqual(timings.attempts_for(self.entry()), result)
        timings.prune_before_bar(720000)
        self.assertEqual(timings.attempts_for(self.entry()), result)

    def test_older_live_cid_does_not_replace_newer_archived_attempt(self):
        timings = EntryTimings()
        self.register(timings, 'older', status='UNKNOWN')
        self.register(timings, 'newer')
        timings.prune_before_bar(360000, keep_cids={'older'})
        result = timings.attempts_for(self.entry())
        self.assertEqual(result['registered'], 2)
        self.assertEqual(result['latest']['client_order_id'], 'newer')
        self.assertEqual(result['ordinary']['latest_id'], 'newer')
        self.assertEqual(timings.order('older')['status'], 'UNKNOWN')

    def test_exact_bar_leg_session_and_position_identity_are_not_mixed(self):
        timings = EntryTimings()
        self.register(timings, 'exact', pid='p')
        self.register(timings, 'new', leg='NEW', pid='p')
        self.register(timings, 'bar', bar=360000, pid='p')
        self.register(timings, 'session', session='other', pid='p')
        self.register(timings, 'position', pid='other')
        timings.prune_before_bar(540000)
        result = timings.attempts_for(self.entry(pid='p'))
        self.assertEqual(result['registered'], 1)
        self.assertEqual(result['latest']['client_order_id'], 'exact')
        self.assertEqual(timings.attempts_for(self.entry(symbol='OTHERUSDT'))['registered'], 0)

    def test_first_send_uses_send_order_not_registration_order(self):
        timings = EntryTimings()
        self.register(timings, 'first-registered', sent=False)
        self.register(timings, 'second-registered', sent=False)
        timings.mark_at('first-registered', 'send', 200, 200.)
        timings.mark_at('second-registered', 'send', 100, 100.)
        timings.prune_before_bar(360000)
        self.assertEqual(timings.first_for(self.entry())['client_order_id'], 'second-registered')

    def test_wall_clock_jump_does_not_reorder_registration_or_first_send(self):
        timings = EntryTimings()
        self.register(timings, 'first', sent=False)
        self.register(timings, 'second', sent=False)
        timings.mark_at('first', 'send', 100, 200.)
        timings.mark_at('second', 'send', 200, 100.)
        timings._rows['second']['registered_epoch_ms'] = -100.
        timings.prune_before_bar(360000)
        result = timings.attempts_for(self.entry())
        self.assertEqual(result['ordinary']['first_registration_ms'], 1.)
        self.assertEqual(result['ordinary']['first_send_ms'], 200.)

    def test_archived_evidence_cannot_be_mutated_by_feedback_consumer(self):
        timings = EntryTimings()
        self.register(timings, 'original')
        timings.prune_before_bar(360000)
        result = timings.attempts_for(self.entry())
        result['latest']['status'] = 'FORGED'
        result['ordinary']['recent_attempts'][0]['status'] = 'FORGED'
        first = timings.first_for(self.entry())
        first['status'] = 'FORGED'
        result = timings.attempts_for(self.entry())
        self.assertEqual(result['latest']['status'], 'CANCELED')
        self.assertEqual(result['ordinary']['recent_attempts'][0]['status'], 'CANCELED')
        self.assertEqual(timings.first_for(self.entry())['status'], 'CANCELED')

    def test_detailed_row_capacity_eviction_also_preserves_plan_counts(self):
        timings = EntryTimings()
        for i in range(2100):
            self.register(timings, str(i))
        result = timings.attempts_for(self.entry())
        self.assertEqual((result['registered'], result['sent']), (2100, 2100))
        self.assertEqual(timings.first_for(self.entry())['client_order_id'], '0')
        self.assertEqual(len(timings._rows), 2048)

    def test_many_retries_compact_to_one_plan_and_six_attempt_samples(self):
        timings = EntryTimings()
        for i in range(500):
            self.register(timings, str(i), sent=False, status='SUBMIT_REJECTED', error=True)
            timings.prune_before_bar(360000)
        result = timings.attempts_for(self.entry())
        self.assertEqual(result['registered'], 500)
        self.assertEqual(len(result['ordinary']['recent_attempts']), 6)
        self.assertEqual(len(timings._evidence.plans), 1)
        self.assertEqual(len(timings._errors), 64)
        self.assertEqual(len(timings._rows), 0)

    def test_plan_and_lookup_indexes_have_fixed_bounds(self):
        timings = EntryTimings()
        timings._evidence.MAX_PLANS = 16
        for i in range(100):
            self.register(timings, str(i), bar=(i+1)*180000)
            timings.prune_before_bar((i+2)*180000)
        self.assertEqual(len(timings._evidence.plans), 16)
        self.assertLessEqual(len(timings._evidence.index), 16)
        self.assertEqual(sum(map(len, timings._evidence.index.values())), 16)
        self.assertEqual(len(timings._rows), 0)
        self.assertEqual(len(timings._plans), 0)
        self.assertEqual(timings.attempts_for(self.entry())['registered'], 0)

    def test_lookup_does_not_scan_other_completed_plans(self):
        timings = EntryTimings()
        self.register(timings, 'selected')
        timings.prune_before_bar(360000)
        class NoScan(dict):
            def __iter__(self):
                raise AssertionError('full evidence iteration')
            def items(self):
                raise AssertionError('full evidence iteration')
            def values(self):
                raise AssertionError('full evidence iteration')
        timings._evidence.plans = NoScan(timings._evidence.plans)
        self.assertEqual(timings.attempts_for(self.entry())['registered'], 1)

    def test_retention_does_not_copy_full_quote_window(self):
        timings = EntryTimings()
        self.register(timings, 'history')
        class NoCopy:
            def __deepcopy__(self, memo):
                raise AssertionError('full quote history copied')
        timings._rows['history']['quote_history'] = NoCopy()
        timings.prune_before_bar(360000)
        self.assertNotIn('quote_history', timings.attempts_for(self.entry())['latest'])

    def test_active_model_skip_is_kept_until_final_detail_freezes(self):
        stats = SessionEntryStats(started_at=0.)
        stats.leg_aware = True
        self.model(stats)
        stats.timings.skipped('AWEUSDT', dict(order_bar_open_ms=180000, strategy_leg='BASE'),
                             'session', 'pending_groups_full', details_factory=lambda: dict(reason='pending_groups_full'))
        stats.timings.prune_before_bar(360000, keep_plans=stats.active_evidence_plans())
        self.assertEqual(stats.snapshot()['recent_unfilled_entries'][0]['order_attempts']['last_skip'], 'pending_groups_full')
        self.model(stats, active=False, revision=2, now=541.)
        stats.prune_before_bar(540000)
        stats.timings.prune_before_bar(540000, keep_plans=stats.active_evidence_plans())
        self.assertEqual(stats.timings._skips, {})
        self.assertEqual(stats.snapshot()['recent_unfilled_entries'][0]['order_attempts']['last_skip'], 'pending_groups_full')


class DualEvidenceLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)

    def test_real_dual_bar_cleanup_preserves_ended_base_before_signal_exit(self):
        h = self.h
        h.event()
        trade = h.trade
        cid, row = next((cid, row) for cid, row in trade.tracked.items() if row['strategy_leg'] == 'BASE')
        with patch('v9711_live.execution.dual_trade.LOG.info') as log:
            trade._entry_result(cid, dict(h.orders[cid], status='CANCELED'))
            terminal = [call for call in log.call_args_list if 'dual entry terminal' in call.args[0]]
            self.assertEqual(len(terminal), 1)
            self.assertIn(cid, terminal[0].args)
        target = dict(symbol='N0USDT', strategy_leg='BASE', quantity=1.,
            position_id=f'dual-test:N0USDT:{h.case.bar}:BASE', entry_bar_open_ms=h.case.bar,
            entry_available_ms=h.case.bar+180000, exit_due_ms=h.case.bar+180000,
            exit_available_ms=h.case.bar+360000)
        h.case.now = h.case.bar/1000+184
        h.payload.update(generated_at_epoch=h.case.now, expires_at_epoch=h.case.now+30,
            bar_open_ms=h.case.bar+180000, candidate_templates=[], signal_revision=1,
            target_positions=[target], portfolio={})
        atomic_write_json(cfg.DESIRED_FILE, h.payload)
        trade.step(now=h.case.now)
        self.assertEqual(trade.session_entries.timings.order(cid), {})
        detail = trade.session_entries.snapshot()['recent_unfilled_entries'][0]
        self.assertEqual(detail['unfilled_reason'], 'ended_unfilled')
        self.assertEqual(detail['order_attempts']['ordinary']['latest_id'], cid)
        self.assertEqual((detail['order_attempts']['registered'], detail['order_attempts']['sent']), (1, 1))
        h.case.now += 180
        h.payload.update(generated_at_epoch=h.case.now, expires_at_epoch=h.case.now+30,
            bar_open_ms=h.case.bar+360000, signal_revision=2, target_positions=[],
            portfolio={'recent_trades': [target]})
        atomic_write_json(cfg.DESIRED_FILE, h.payload)
        trade.step(now=h.case.now)
        detail = trade.session_entries.snapshot()['recent_unfilled_entries'][0]
        self.assertFalse(detail['signal_active'])
        self.assertEqual(detail['order_attempts']['ordinary']['latest_id'], cid)


if __name__ == '__main__':
    unittest.main()
