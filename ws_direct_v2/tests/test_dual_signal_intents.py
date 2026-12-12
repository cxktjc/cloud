"""Regression: all 842 templates must not become 842 signal intents."""
import json
import unittest
from unittest.mock import Mock

from tests import test_dual_signal as fixtures
from v9711_live import config as cfg
from v9711_live.dual_signal_logic import fresh_prices, select_dual_orders
from v9711_live.market_data import PriceQuote, PriceSnapshot
from v9711_live.terminal_view import TerminalView


class DualSignalIntentTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualSignalTests('test_same_status_heartbeat_does_not_repeat_mysql_reads_or_model_entries')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.now, self.bar = self.h.case.now, self.h.bar

    def row(self, symbol, leg='BASE', price=97., bar=None):
        bar = self.bar if bar is None else bar
        return dict(symbol=symbol, strategy_leg=leg, limit_price=price,
                    order_bar_open_ms=bar, plan_key=f'{symbol}:{bar}:{leg}')

    def quote(self, symbol, price, *, age=0):
        return PriceQuote(symbol, price, int((self.now-age)*1000), self.now, 1)

    def test_user_842_candidates_example_includes_new_at_wider_distance(self):
        rows = [self.row('GRVTUSDT', price=.087009), self.row('B2USDT', 'NEW', .3889275),
                self.row('POWERUSDT', price=.0578896)]
        prices = {'GRVTUSDT':.0886, 'B2USDT':.3969, 'POWERUSDT':.05908}
        for i in range(839):
            symbol = f'FAR{i}'
            rows.append(self.row(symbol, price=.75))
            prices[symbol] = 1.
        desired, stats = select_dual_orders(rows, {s:self.quote(s,p) for s,p in prices.items()}, now=self.now)
        self.assertEqual(len(rows),842)
        self.assertEqual([(r['symbol'],r['strategy_leg']) for r in desired],[('B2USDT','NEW'),('GRVTUSDT','BASE')])
        self.assertEqual(stats['near_place_candidates'],2)

    def test_pair_shares_new_anchor_but_base_only_uses_own_limit_and_negative_gap_is_valid(self):
        rows = [self.row('PAIR','NEW',97.5),self.row('PAIR','BASE',97.),
                self.row('SOLO'),self.row('BELOW')]
        quotes = {s:self.quote(s,p) for s,p in dict(PAIR=99.2,SOLO=99.2,BELOW=96.).items()}
        desired, _ = select_dual_orders(rows,quotes,now=self.now)
        self.assertEqual({(r['symbol'],r['strategy_leg']) for r in desired},
                         {('PAIR','NEW'),('PAIR','BASE'),('BELOW','BASE')})
        base = next(r for r in desired if r['symbol']=='PAIR' and r['strategy_leg']=='BASE')
        self.assertGreater(base['gap'],.0185)
        self.assertLess(base['admission_anchor_gap'],.0185)

    def test_base_only_signal_discovery_stays_at_existing_ceiling(self):
        rows = [self.row('SOLO'), self.row('PAIR','NEW',96.7), self.row('PAIR','BASE',97.)]
        quotes = {'SOLO':self.quote('SOLO',99.1), 'PAIR':self.quote('PAIR',99.1)}
        desired, _ = select_dual_orders(rows,quotes,now=self.now)
        self.assertEqual({(r['symbol'],r['strategy_leg']) for r in desired},set())

    def test_incumbent_is_retained_only_with_quote_current_bar_and_no_model_holding(self):
        row = self.row('X')
        kwargs = dict(now=self.now,incumbents={row['plan_key']})
        desired, _ = select_dual_orders([row],{'X':self.quote('X',110.)},**kwargs)
        self.assertEqual(desired[0]['reason'],'incumbent_kept')
        for rows,quotes,held in (([row],{},[]),([],{'X':self.quote('X',96.)},[]),
                ([self.row('X',bar=self.bar-cfg.BAR_MS)],{'X':self.quote('X',96.)},[]),
                ([row],{'X':self.quote('X',96.)},[dict(symbol='X')])):
            desired, _ = select_dual_orders(rows,quotes,held_positions=held,**kwargs)
            self.assertEqual(desired,[])

    def test_step_publishes_filtered_intents_and_counts_between_panel_refreshes(self):
        signal = self.h.signal()
        def snapshot(price, age=0):
            return PriceSnapshot(1,'',self.now,'ok',{'X':self.quote('X',price,age=age)})
        signal._display_prices = Mock(last_read_healthy=True)
        signal._display_prices.read.return_value = snapshot(100.)
        first = signal.step()
        self.assertEqual(len(first['candidate_templates']),2)
        self.assertEqual(first['desired'],[])
        signal._display_prices.read.return_value = snapshot(99.2)
        admitted = signal.step()
        self.assertEqual(len(admitted['desired']),2)
        self.assertEqual(admitted['intent_counts']['place'],2)
        self.assertEqual(signal.view.render.call_count,1)  # Assessment is not tied to display refresh.
        signal._display_prices.read.return_value = snapshot(110.)
        kept = signal.step()
        self.assertEqual(kept['intent_counts']['keep'],2)
        self.assertEqual(kept['intent_counts']['total_place'],2)
        signal._display_prices.read.return_value = snapshot(99.2,age=cfg.PRICE_EXCHANGE_MAX_AGE_SECONDS+1)
        signal._next_display = 0
        withdrawn = signal.step()
        self.assertEqual(withdrawn['desired'],[])
        self.assertEqual(withdrawn['intent_counts']['cancel'],2)
        self.assertEqual(len(withdrawn['candidate_templates']),2)
        self.assertEqual(json.loads(cfg.DESIRED_FILE.read_text())['desired'],[])
        text = TerminalView()._format(signal.view.render.call_args.kwargs)
        self.assertIn('信号应挂单(0)',text)
        self.assertIn('全候选=2',text)
        self.assertIn('撤回=2',text)
        self.assertEqual(first['signal_revision'],withdrawn['signal_revision'])
        signal.store.update.assert_called_once()

    def test_missing_unhealthy_snapshot_and_individually_stale_or_future_quotes(self):
        snapshot = PriceSnapshot(1,'',self.now,'ok',{
            'FRESH':self.quote('FRESH',1.),
            'STALE':self.quote('STALE',1.,age=cfg.PRICE_EXCHANGE_MAX_AGE_SECONDS+1),
            'FUTURE':self.quote('FUTURE',1.,age=-6)})
        self.assertEqual(set(fresh_prices(snapshot,now=self.now)),{'FRESH'})
        self.assertEqual(fresh_prices(None,now=self.now),{})
        signal = self.h.signal()
        snapshot = PriceSnapshot(1,'',self.now,'ok',{'X':self.quote('X',99.2)})
        signal._display_prices = Mock(last_read_healthy=True)
        signal._display_prices.read.return_value = snapshot
        self.assertEqual(len(signal.step()['desired']),2)
        signal._display_prices.last_read_healthy = False
        self.assertEqual(signal.step()['desired'],[])
        signal._display_prices.last_read_healthy = True
        signal._display_prices.read.return_value = None
        self.assertEqual(signal.step()['desired'],[])
