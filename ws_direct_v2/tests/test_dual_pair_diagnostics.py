"""Explain missing legs with actual filters/risk, without trading or cleanup."""
from copy import deepcopy
from dataclasses import replace
import json
import unittest
from unittest.mock import Mock

from tests import test_dual_signal as signal_fixtures
from tests import test_dual_trade as trade_fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.dual_signal import build_dual_candidates
from v9711_live.execution.dual_diagnostics import pair_diagnostics, pair_lines
from v9711_live.execution.terminal import TradeTerminalView


class DualPairDiagnosticTests(unittest.TestCase):
    def setUp(self):
        self.h = trade_fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade

    def test_base_only_order_displays_exact_missing_new_qv_and_both_prices(self):
        def single(**kw):
            prepared = self.trade.client.prepare_limit(kw['symbol'],kw['limit_price'],kw['notional'])
            return self.h.batch([dict(symbol=kw['symbol'],newClientOrderId=kw['client_order_id'],
                                     quantity=prepared['qty'],price=prepared['price'])])[0]
        self.trade.client.place_limit_for_bar = Mock(side_effect=single)
        self.h.payload['candidate_templates'] = [r for r in self.h.payload['candidate_templates'] if r['strategy_leg']=='BASE']
        self.h.payload['entry_eligibility'] = {'N0USDT':dict(qv20=15.,dvol20=.005,reference_price=1.,
            thresholds={'NEW':10.,'BASE':20.},blocked={'NEW':['qv_above_threshold'],'BASE':[]})}
        atomic_write_json(cfg.DESIRED_FILE,self.h.payload)
        self.h.event()
        self.assertEqual(len(self.trade.tracked),1)
        self.assertEqual(next(iter(self.trade.tracked.values()))['strategy_leg'],'BASE')
        self.trade.step(now=self.h.case.now)
        feedback = json.loads(cfg.EXECUTION_FEEDBACK_FILE.read_text(encoding='utf-8'))
        text = TradeTerminalView()._format(feedback)
        for part in ('双挂单逐腿判断','NEW 偏移2.5% 限价=0.975','QV20=15 > NEW阈值=10',
                     'BASE 偏移3%','已挂单','QV超阈值=1'):
            self.assertIn(part,text)
        self.assertFalse(self.trade.positions)
        self.assertEqual(len(self.h.batches),1)

    def test_filter_diagnostics_preserve_candidate_set_and_multiple_failure_causes(self):
        h = signal_fixtures.DualSignalTests('test_q08_pair_q08_to_q20_single_and_past_only_dvol')
        h.setUp()
        self.addCleanup(h.doCleanups)
        bars = {'PAIR':h.rows,'BASE':[replace(b,quote_volume=15.) for b in h.rows],
                'HIGH':[replace(b,quote_volume=30.,low=97.) for b in h.rows],
                'ZERO':[replace(b,quote_volume=0.) for b in h.rows]}
        features = {}
        rows,_ = build_dual_candidates(bars,bars,h.bar,h.thresholds,price_reference='previous_close',diagnostics=features)
        plain,_ = build_dual_candidates(bars,bars,h.bar,h.thresholds,price_reference='previous_close')
        self.assertEqual(rows,plain)
        self.assertEqual({(r['symbol'],r['strategy_leg']) for r in rows},
                         {('PAIR','NEW'),('PAIR','BASE'),('BASE','BASE')})
        self.assertEqual(features['BASE']['blocked']['NEW'],['qv_above_threshold'])
        self.assertEqual(features['HIGH']['blocked']['BASE'],['qv_above_threshold','dvol_above_cap'])
        self.assertEqual(features['ZERO']['blocked']['NEW'],['qv_nonpositive'])
        missing = {}
        rows,_ = build_dual_candidates(bars,bars,h.bar,None,price_reference='previous_close',diagnostics=missing)
        self.assertEqual(missing['PAIR']['blocked']['NEW'],['warmup_unavailable'])
        self.assertFalse(rows)

    def test_diagnostics_distinguish_quote_risk_and_old_signal_and_are_read_only(self):
        payload,status = self.trade._load_dual_signal(self.h.case.now)
        prices = self.trade.market.entry_prices({'N0USDT'})
        self.trade.market.admission_quote = Mock(return_value=dict(selected=1.1))
        before = deepcopy(self.trade.ledger.state)
        data = pair_diagnostics(self.trade,payload,status,now=self.h.case.now,prices=prices)
        self.assertIn('锚点距离',data['rows'][0]['legs']['NEW']['reason'])
        self.assertEqual(self.trade.ledger.state,before)
        self.trade.market.admission_quote.return_value = dict(selected=None,missing_reason='admission_quote_expired')
        data = pair_diagnostics(self.trade,payload,status,now=self.h.case.now,prices=prices)
        self.assertIn('无有效准入报价',data['rows'][0]['legs']['NEW']['reason'])
        self.trade.market.admission_quote.return_value = dict(selected=1.001)
        self.trade.ledger.state['dual_slot_locks'] = {str(i):self.h.case.now+30 for i in range(4)}
        before = deepcopy(self.trade.ledger.state)
        data = pair_diagnostics(self.trade,payload,status,now=self.h.case.now,prices=prices)
        self.assertIn('4个持仓名额',data['rows'][0]['legs']['BASE']['reason'])
        self.assertEqual(self.trade.ledger.state,before)
        self.trade.ledger.state['dual_slot_locks'] = {}
        # Minimum quantity uplift can make a seemingly empty account fail 3x.
        self.trade.ledger.state['realized_balance'] = 1.
        data = pair_diagnostics(self.trade,payload,status,now=self.h.case.now,prices=prices)
        self.assertIn('超过3x',data['rows'][0]['legs']['NEW']['reason'])
        # An older publisher with no per-leg evidence must not invent QV failure.
        payload['candidate_templates'] = payload['candidate_templates'][1:]
        text = '\n'.join(pair_lines(pair_diagnostics(self.trade,payload,status,now=self.h.case.now,prices=prices)))
        self.assertIn('原因待确认',text)
        self.assertNotIn('QV20=',text)
        self.assertFalse(self.h.batches)
        self.trade.client.cancel.assert_not_called()
        self.trade.client.query_exact_order.assert_not_called()

    def test_warmup_pause_shows_global_reason_and_order_priority(self):
        self.h.event()
        payload = dict(self.h.payload,signal_ready=False,readiness_reason='warmup_or_completed_features_unavailable')
        before = deepcopy(self.trade.ledger.state)
        data = pair_diagnostics(self.trade,payload,'valid',now=self.h.case.now,
                                prices=self.trade.market.entry_prices({'N0USDT'}))
        text = '\n'.join(pair_lines(data))
        self.assertIn('全局入场暂停：warmup_or_completed_features_unavailable',text)
        self.assertIn('已挂单',text)
        self.assertEqual(self.trade.ledger.state,before)
