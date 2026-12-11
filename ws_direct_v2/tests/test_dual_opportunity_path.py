"""Distinguish queue loss, admission refusal and final ingress rebound rejection."""
from copy import deepcopy
import json
import time
import unittest
from unittest.mock import patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.execution.terminal import TradeTerminalView


class DualOpportunityPathTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade
        self.market = self.trade.market
        self.trade._load_dual_signal(self.h.case.now)
        self.market.events.enable_ingress_screening()
        self.market.coalesce_equal_trades = True

    def attempts(self, leg='NEW'):
        return self.trade.session_entries.timings.attempts_for(dict(symbol='N0USDT',strategy_leg=leg,
            entry_bar_open_ms=self.h.case.bar,signal_session_id='dual-test',position_id=''))

    def test_qualifying_event_reaches_owner_and_sends_both_exact_legs(self):
        before = self.market.counts['decided']
        self.h.event(price=1.017)
        self.assertGreater(self.market.counts['decided'],before)
        self.assertEqual(len(self.h.batches),1)
        self.assertEqual(len(self.h.batches[0]),2)
        for leg in ('NEW','BASE'):
            self.assertEqual(self.attempts(leg)['sent'],1)
            self.assertEqual(self.attempts(leg)['latest']['status'],'NEW')
        stages = self.trade._dual_opportunity_snapshot(self.h.case.now)[self.h.case.bar]
        self.assertEqual((stages['owner_events'], stages['registered']), (1, 2))

    def test_entry_is_reserved_before_position_maintenance_and_queue_wait_is_real(self):
        self.market.update('N0USDT','1.017',int(self.h.case.now*1000))
        tick = self.market.events.get_nowait()
        self.addCleanup(self.market.events.task_done)
        time.sleep(.02)
        observed = []
        def check_exits(*args):
            observed.append(len(self.h.batches))
        with patch.object(self.trade,'_check_exits',side_effect=check_exits):
            self.market.decide(tick,self.trade.on_tick)
        self.assertEqual(observed,[1])
        latency = self.attempts('NEW')['latest']['latencies_ms']
        self.assertGreaterEqual(latency['queue_wait'],10.)
        self.assertIn('dequeued_to_callbacks_done',latency)
        self.assertIn('callbacks_done_to_signal_loaded',latency)
        self.assertLess(latency['dequeued_to_decision'],10.)
        self.assertIn('decision_to_registered',latency)

    def test_far_screening_preserves_crossing_and_vacancy_admission_survives_rebound(self):
        stamp = int(self.h.case.now*1000)
        for price in ('1.04','1.017','1.04'):
            self.market.update('N0USDT',price,stamp)
        seen = []
        def owner(tick):
            seen.append(tick.price)
            return self.trade.on_tick(tick)
        while not self.market.events.empty():
            tick = self.market.events.get_nowait()
            try:
                if tick is not None:
                    self.market.decide(tick,owner)
            finally:
                self.market.events.task_done()
        self.assertEqual(seen,['1.04','1.017','1.04'])
        self.assertEqual(self.market.counts['screened_far'],0)
        self.assertEqual(len(self.h.batches),1)
        for leg in ('NEW','BASE'):
            attempt = self.attempts(leg)
            self.assertEqual((attempt['registered'],attempt['sent']),(1,1))
            self.assertEqual(attempt['latest']['status'],'NEW')
            self.assertAlmostEqual(attempt['latest']['admission_price'],1.017)
            self.assertEqual(attempt['latest']['entry_send_check'],'vacancy_preserved')
            self.assertFalse(attempt['last_error'])

    def test_near_queue_event_outside_initial_admission_records_both_legs_without_ids(self):
        before = deepcopy(self.trade.ledger.state)
        with patch('v9711_live.execution.dual_trade.LOG.info') as log:
            self.h.event(price=1.0195)
            for _ in range(20):
                self.h.event(price=1.0195)
            self.assertEqual(log.call_count,1)
        self.assertFalse(self.h.batches)
        self.assertEqual(self.trade.ledger.state,before)
        self.assertFalse(self.trade.ledger.intents)
        for leg in ('NEW','BASE'):
            attempt = self.attempts(leg)
            self.assertEqual(attempt['last_skip'],'dual_admission_distance_rejected')
            self.assertEqual(attempt['registered'],0)
            detail = attempt['last_skip_detail']
            self.assertEqual(detail['stage'],'admission')
            self.assertEqual(detail['pending_groups'],0)
            self.assertAlmostEqual(detail['selected'],1.0195)
            self.assertAlmostEqual(detail['rotation']['challenger_gap'],.0195)
        stages = self.trade._dual_opportunity_snapshot(self.h.case.now)[self.h.case.bar]
        self.assertEqual(stages['owner_events'], 1)
        self.assertEqual(stages['blocked']['dual_admission_distance_rejected'], 2)
        self.trade.step(now=self.h.case.now)
        feedback = json.loads(cfg.EXECUTION_FEEDBACK_FILE.read_text(encoding='utf-8'))
        feedback['session_entry_stats']['recent_unfilled_entries'] = [dict(symbol='N0USDT',
            strategy_leg='NEW',entry_bar_open_ms=self.h.case.bar,entry_available_ms=self.h.case.bar+180000,
            signal_active=False,unfilled_reason='local_not_sent',order_attempts=self.attempts())]
        text = TradeTerminalView()._format(feedback)
        self.assertIn('本次报价未通过首次准入或相对换单条件',text)
        self.assertIn('该原因首次准入检查=',text)
        self.assertIn('普通组=0/8',text)
        self.assertIn('候选bar阶段:',text)
        self.assertIn('owner事件=1',text)
        self.assertIn('dual_admission_distance_rejected=2',text)

    def test_expired_account_stream_does_not_block_entry_registration_or_send(self):
        self.trade._stream_health.return_value=dict(fresh=False,reason='account stream expired')
        self.trade._precision_ready = True

        self.h.event(price=1.017)
        self.assertEqual(len(self.h.batches),1)
        self.assertEqual(len(self.trade.tracked),2)
        for leg in ('NEW','BASE'):
            attempt=self.attempts(leg)
            self.assertEqual((attempt['registered'],attempt['sent']),(1,1))

    def test_missing_metadata_and_unavailable_quotes_have_distinct_pre_id_evidence(self):
        self.trade._precision_ready = False
        self.h.event(price=1.017)
        self.assertEqual(self.attempts()['last_skip'],'dual_metadata_not_ready')
        self.trade._precision_ready = True
        with patch.object(self.market,'admission_quote',return_value=dict(selected=None,
                tick=None,bid0=None,reason='admission_quote_expired')):
            self.trade._admit_symbol('N0USDT',None,self.h.case.now)
        self.assertEqual(self.attempts()['last_skip'],'admission_quote_expired')
        self.assertEqual(len(self.attempts()['reservation_rejections']),2)
        self.assertFalse(self.h.batches)


if __name__ == '__main__':
    unittest.main()
