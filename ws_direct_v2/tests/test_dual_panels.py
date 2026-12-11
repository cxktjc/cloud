"""Full original panels, independent leg diagnostics and legacy-orphan upgrade."""
from copy import deepcopy
import json
from unittest.mock import Mock
import unittest

from tests import test_dual_trade as trade_fixtures
from tests import test_dual_signal as signal_fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.terminal_view import TerminalView
from v9711_live.execution.terminal import TradeTerminalView
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.stats import compute_comparison
from v9711_live.execution.nonblocking_io import NetworkIO, NetworkPending
from v9711_live.market_data import PriceQuote, PriceSnapshot


class DualPanelTests(unittest.TestCase):
    def setUp(self):
        self.h = trade_fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade

    def test_signal_full_panel_keeps_original_sections_and_shows_both_tiers(self):
        h = signal_fixtures.DualSignalTests('test_same_status_heartbeat_does_not_repeat_mysql_reads_or_model_entries')
        h.setUp()
        self.addCleanup(h.doCleanups)
        signal = h.signal()
        signal._display_prices = Mock(last_read_healthy=True)
        signal._display_prices.read.return_value = PriceSnapshot(1,'',h.case.now,'ok',
            {'X':PriceQuote('X',98.,int(h.case.now*1000),h.case.now,1)})
        signal.step()
        fields = signal.view.render.call_args.kwargs
        text = TerminalView()._format(fields)
        for part in ('v9711 WS-DIRECT v2 SIGNAL','信号累计收益','信号总收益','最近3候选',
                     '上一次完成持仓','QV阈值: NEW q08','BASE q20','X[NEW]','X[BASE]',
                     'signal_position_cap=4','contract=3'):
            self.assertIn(part,text)
        self.assertNotIn('signal_position_cap=3',text)
        restored = DualTrade(enabled=False,nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        self.assertIsInstance(restored.view,TradeTerminalView)

    def test_one_leg_fill_cannot_hide_other_leg_missed_entry_or_its_timing(self):
        self.h.event()
        new = self.h.fill('NEW')
        targets = [dict(symbol='N0USDT',strategy_leg=leg,entry_bar_open_ms=self.h.case.bar,
                        position_id='model:'+leg,quantity=1.,entry_price=1.,exit_due_ms=self.h.case.bar+1080000)
                   for leg in ('NEW','BASE')]
        self.trade.session_entries.observe_signal(dict(signal_ready=True,signal_session_id='dual-test',
            portfolio={},target_positions=targets),status='valid',now=self.h.case.bar/1000+181)
        session = self.trade.session_entries.snapshot()
        self.assertEqual((session['signal_entries'],session['trade_filled_entries'],session['unfilled_entries']),(2,1,1))
        row = session['recent_unfilled_entries'][0]
        self.assertEqual(row['strategy_leg'],'BASE')
        self.assertEqual(row['order_attempts']['registered'],1)
        self.assertNotEqual(row['first_order_timing']['client_order_id'],new)
        self.assertEqual(row['first_order_timing']['strategy_leg'],'BASE')

    def test_original_trade_panel_renders_diagnostics_and_independent_positions(self):
        self.h.event()
        self.h.fill('NEW')
        self.h.fill('BASE')
        self.trade.market.metrics = Mock(return_value=dict(healthy=True,queue=0,recent_errors=[
            dict(last_epoch=self.h.case.now,source='tick',group=6,count=2,recovered=False,error='test disconnect')]))
        self.trade.step(now=self.h.case.now)
        fields = json.loads(cfg.EXECUTION_FEEDBACK_FILE.read_text(encoding='utf-8'))
        self.assertEqual(len(fields['comparison']['positions']['actual']),2)
        text = TradeTerminalView()._format(fields)
        for part in ('当前实际持仓','trade实际累计收益','signal模型累计收益','差异 signal-trade',
                     '持仓浮盈差异','WS 最近报错','group=6','次数=2','本次启动漏开统计',
                     'Entry plan:','4普通仓+2额外BASE/8笔普通挂单/3笔补挂/普通3x','N0USDT[NEW]','N0USDT[BASE]',
                     'trade_cap=6','pending_order_cap=8','补挂单=0/3','额外BASE普通通道'):
            self.assertIn(part,text)
        self.assertNotIn('8有效挂单/3仓限制',text)

    def test_comparison_matches_same_leg_and_bar_without_combining_same_symbol(self):
        rows = [dict(symbol='X',strategy_leg=leg,entry_bar_open_ms=180000,entry_price=1.,quantity=2.)
                for leg in ('NEW','BASE')]
        original = deepcopy(rows)
        result = compute_comparison(actual_positions=rows[:1],open_orders=[],
            signal_portfolio=dict(initial_equity=15.,realized_balance=15.,positions=rows),
            target_positions=[],price_map={'X':1.1},realized_balance=15.,leg_aware=True,
            max_positions=4,max_pending_orders=4)
        self.assertEqual(result['signal']['position_count'],2)
        self.assertEqual(result['difference']['matched_position_count'],1)
        self.assertEqual(result['difference']['signal_only_position_count'],1)
        self.assertAlmostEqual(result['signal']['unrealized_pnl'],.4)
        self.assertEqual(rows,original)

    def test_flat_legacy_cleanup_does_not_block_new_contract_for_other_symbols(self):
        ledger = self.trade.ledger
        cid = cfg.ORDER_CLIENT_PREFIX+'_close_orphan'
        ledger.state['strategy_version'] = cfg.VERSION
        ledger.state['forced_close_cleanup'] = {'XPINUSDT':dict(client_order_id=cid,
            order_id='',reason='confirmed_manual_flat',next_query_epoch=0)}
        ledger.register(symbol='XPINUSDT',client_order_id=cid,kind='close',qty=1.)
        ledger.save()
        upgraded = DualTrade(enabled=False,nonblocking_io=False)
        self.addCleanup(upgraded.shutdown_io)
        self.assertTrue(upgraded._dual_active)
        self.assertTrue(upgraded.ledger.owns_client(cid))
        self.assertIn('XPINUSDT',upgraded.ledger.state['forced_close_cleanup'])
        payload,status = upgraded._load_dual_signal(self.h.case.now)
        self.assertEqual(status,'valid')
        self.assertEqual(set(upgraded._dual_templates['N0USDT']),{'NEW','BASE'})
        candidate = dict(payload['candidate_templates'][0],symbol='XPINUSDT')
        precision = Mock(return_value=dict(ok=False))
        upgraded.dual_book.reserve(candidate,prices={},prepare=precision)
        precision.assert_called_once()  # Historical row does not block the symbol.
        upgraded.client.query_exact_order = Mock(return_value=(None,False))
        upgraded._cleanup_forced_close_orders(now=self.h.case.now)
        upgraded.client.query_exact_order.assert_not_called()
        self.assertTrue(upgraded.ledger.owns_client(cid))
        upgraded.market = self.trade.market
        upgraded.client.enabled,upgraded.client.dry_run = True,False
        upgraded.client.stream = self.trade.client.stream
        upgraded._account_deadline = self.h.case.now+1000
        upgraded.client._post_batch_orders = Mock(side_effect=self.h.batch)
        self.h.trade = upgraded
        self.h.event()
        self.assertEqual(len(self.h.batches),1)
        self.assertEqual(len(upgraded.tracked),2)
        self.assertTrue(upgraded.ledger.owns_client(cid))
        io = upgraded._network_io = NetworkIO(workers=1)
        keys = [('query','get_order_by_client_order_id','XPINUSDT',cid),('query','get_open_orders','XPINUSDT')]
        try:
            for key in keys:
                with self.assertRaises(NetworkPending):
                    io.poll(key,lambda:[])
            upgraded._drain_network()
            self.assertFalse(io._query_keys)  # No orphan query work retained by this strategy.
        finally:
            io.shutdown()
            upgraded._network_io = None
