"""Offline regression: exact rotation evidence, bounded rechecks and unsent retry."""
from unittest.mock import patch
import unittest

from tests import test_rotation_reentry as reentry
from tests import test_dual_vacancy_send_policy as vacancy
from tests import test_dual_capacity_follow as follows
from v9711_live import config as cfg
from v9711_live.execution.submit_errors import ConfirmedSubmitRejection, EntryQuoteUnavailable, EntrySendGateRejection


class ReentryEvidenceTests(unittest.TestCase):
    def test_post_cancel_rotation_freezes_the_live_quote_used_to_authorize_it(self):
        h = reentry.RotationReentryTests('test_rotated_pair_can_return_on_a_new_real_touch_with_new_cids')
        h.setUp()
        self.addCleanup(h.doCleanups)
        victims = h.rotate_pair()
        for row in victims:
            h.terminate(row)
        h.h.case.now += .01
        original = h.market.admission_quote
        def read(symbol, **kwargs):
            if symbol != 'N0USDT':
                return original(symbol, **kwargs)
            value = 1.018 if 'event' in kwargs else 1.01
            return dict(selected=value, tick=value, bid0=None, source='tick',
                timing=dict(received_epoch_ms=h.h.case.now*1000))
        # New source evidence exists and final socket-time quote also qualifies.
        h.market.update('N0USDT', '1.01', int(h.h.case.now*1000))
        with patch.object(h.market, 'admission_quote', side_effect=read):
            self.assertTrue(h.trade._admit_symbol('N0USDT', None, h.h.case.now))
        self.assertEqual(len(h.h.batches), 6)
        self.assertEqual(len(h.rows()), 2)
        for row in h.rows():
            self.assertNotEqual(row['entry_qualified_by'], 'none')
            self.assertEqual(row['entry_tick'], 1.01)
            self.assertEqual(row['entry_admission_mode'], 'distance_rotation')
            self.assertEqual(row['last_status'], 'NEW')


class RecheckToleranceTests(unittest.TestCase):
    def setUp(self):
        self.h = vacancy.VacancySendPolicyTests('test_rotation_still_sends_when_latest_price_within_saved_ceiling')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade, self.market = self.h.trade, self.h.market

    def prepare(self):
        self.h.build(8)
        work, done = self.h.defer('N8USDT', 1.014)
        cid, row = next((c,r) for c,r in self.trade.tracked.items()
            if r['symbol'] == 'N8USDT' and r['strategy_leg'] == 'NEW')
        ceiling = self.trade.client.entry_gate['entry_gap_limits'][cid]
        return work, done, cid, row, ceiling

    def test_exact_001_allowance_sends_original_pair_without_compounding(self):
        work, _, cid, row, ceiling = self.prepare()
        self.h.quote('N8USDT', row['limit_price']*(1+ceiling+.001))
        for _ in range(3):
            checked = self.trade._entry_quote_send_snapshot('N8USDT', cid, row['limit_price'])
            self.assertNotEqual(checked['entry_qualified_by'], 'none')
            self.assertAlmostEqual(checked['entry_gap_ceiling'], ceiling+.001)
        self.h.assert_pair_sent_original(work)
        self.assertEqual(row['entry_gap_ceiling'], ceiling)
        timing = self.trade.session_entries.timings.order(cid)
        self.assertAlmostEqual(timing['entry_recheck_original_ceiling'], ceiling)
        self.assertAlmostEqual(timing['entry_recheck_tolerance'], .001)

    def test_more_than_001_still_rejected(self):
        work, _, cid, row, ceiling = self.prepare()
        self.h.quote('N8USDT', row['limit_price']*(1+ceiling+.00101))
        result = self.trade._entry_quote_send_snapshot('N8USDT', cid, row['limit_price'])
        self.assertEqual(result['entry_qualified_by'], 'none')
        result = work()
        self.assertTrue(all(isinstance(error, EntryQuoteUnavailable) for _, error in result.values()))
        self.assertEqual(len(self.h.h.batches), 8)

    def test_legacy_far_does_not_gain_dual_tolerance(self):
        _, _, cid, row, ceiling = self.prepare()
        self.trade.client.entry_gate['dual_contract'] = False
        self.h.quote('N8USDT', row['limit_price']*(1+ceiling+.00001))
        result = self.trade._entry_quote_send_snapshot('N8USDT', cid, row['limit_price'])
        self.assertEqual(result['entry_qualified_by'], 'none')
        self.assertEqual(result['entry_recheck_tolerance'], 0)

    def test_tolerance_cannot_replace_a_failed_source(self):
        _, _, cid, row, _ = self.prepare()
        self.market.group_failed(1, 'offline disconnect')
        result = self.trade._entry_quote_send_snapshot('N8USDT', cid, row['limit_price'])
        self.assertEqual(result['entry_qualified_by'], 'none')

    def test_only_bid_just_over_original_ceiling_keeps_both_legs(self):
        work, _, cid, row, ceiling = self.prepare()
        self.h.quote('N8USDT', 1.08)
        self.market.book.group_connected(1)
        self.market.update_book('N8USDT', str(row['limit_price']*(1+ceiling+.000055)),
            '2', int(self.h.h.case.now*1000), 1)
        result = self.h.assert_pair_sent_original(work)
        checked = result[cid][0]['_entry_send_quote']
        self.assertEqual(checked['entry_qualified_by'], 'depth')
        self.assertGreater(checked['entry_depth_gap'], ceiling)
        self.assertEqual(len(result), 2)

    def test_missing_or_unqualified_evidence_retries_without_another_frame(self):
        for missing in (True, False):
            with self.subTest(missing=missing):
                # A fresh helper is needed: successful paired ownership must
                # not be overwritten to force a second entry in this fixture.
                helper = vacancy.VacancySendPolicyTests('test_rotation_still_sends_when_latest_price_within_saved_ceiling')
                helper.setUp()
                try:
                    work, done = helper.defer()
                    quotes = helper.trade.client.entry_gate['admitted_entry_quotes']
                    if missing:
                        quotes.clear()
                    else:
                        for detail in quotes.values():
                            detail['entry_qualified_by'] = 'none'
                    result = work()
                    self.assertTrue(all(isinstance(error, EntrySendGateRejection) for _,error in result.values()))
                    done(result, None)
                    self.assertFalse(helper.h.batches)
                    self.assertTrue(all(r['retry'] and r['local_unsent_retry']
                        for r in helper.trade.ledger.state['dual_entry_outcomes'].values()))
                    helper.h.case.now += .3
                    helper.trade.step(now=helper.h.case.now)
                    self.assertEqual(len(helper.h.batches), 1)
                    self.assertEqual(len(helper.trade.tracked), 2)
                finally:
                    helper.doCleanups()

    def test_wrong_symbol_is_not_recoverable_evidence_absence(self):
        _, _, cid, row, _ = self.prepare()
        with self.assertRaises(ConfirmedSubmitRejection) as raised:
            self.trade._entry_quote_send_snapshot('N1USDT', cid, row['limit_price'])
        self.assertNotIsInstance(raised.exception, EntrySendGateRejection)

    def test_obviously_uncompetitive_quote_skips_incumbent_retention_scans(self):
        self.h.build(8)
        original = self.trade._plan_retained
        def retained(row):
            self.assertEqual(row['symbol'], 'N8USDT', 'unneeded incumbent identity scan')
            return original(row)
        with patch.object(self.trade, '_plan_retained', side_effect=retained):
            self.h.h.event('N8USDT', 1.018)
        self.assertEqual(len(self.h.h.batches), 8)
        self.assertTrue(self.trade._dual_rotation_last['improvement_upper_bound'])

    def test_known_unsent_ordinary_error_does_not_poison_confirmed_new_follow(self):
        h = follows.DualCapacityFollowTests('test_follow_quantity_is_fixed_and_withdrawal_cancels_original_identity')
        h.setUp()
        self.addCleanup(h.doCleanups)
        jobs = []
        def hold(key, work, done, **kwargs):
            if key[0] == 'entry_batch':
                jobs.append((work, done))
        original_bar = h.h.case.bar
        with patch.object(h.trade, '_run_network', side_effect=hold):
            h.h.event(price=1.018)
        self.assertEqual(len(jobs), 1)
        h.trade.client.entry_gate['admitted_entry_quotes'].clear()
        work, done = jobs[0]
        done(work(), None)
        self.assertFalse(h.trade.tracked)
        h.h.case.bar += cfg.BAR_MS
        h.h.case.now = h.h.case.bar/1000+1
        h.publish([h.target(bar=original_bar)])
        h.trade.step(now=h.h.case.now)
        self.assertEqual(len(h.singles), 1)
        self.assertTrue(next(iter(h.trade.tracked.values()))['signal_follow'])


if __name__ == '__main__':
    unittest.main()
