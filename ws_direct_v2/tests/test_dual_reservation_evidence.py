"""Historical pre-CID rejection evidence, isolated by session/bar/leg."""
from copy import deepcopy
import json
import unittest
from unittest.mock import Mock, patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.execution.terminal import TradeTerminalView
from v9711_live.execution.ws_market import Tick


class DualReservationEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade

    def entry(self, leg='BASE', *, bar=None, session='dual-test'):
        return dict(symbol='N0USDT',strategy_leg=leg,position_id='',
                    entry_bar_open_ms=self.h.case.bar if bar is None else bar,
                    signal_session_id=session)

    def attempts(self, leg='BASE', **kwargs):
        return self.trade.session_entries.timings.attempts_for(self.entry(leg,**kwargs))

    def test_snapshot_logs_once_per_plan_reason_and_survives_changing_book(self):
        locks = {str(i):self.h.case.now+30 for i in range(4)}
        self.trade.ledger.state['dual_slot_locks'] = dict(locks)
        before = deepcopy(self.trade.ledger.state)
        with patch('v9711_live.execution.dual_trade.LOG.info') as log:
            summary_count = lambda: sum(call.args[0] == 'dual reservation rejected summary=%s'
                                        for call in log.call_args_list)
            for _ in range(20):
                self.h.event()
            self.assertEqual(summary_count(),1)  # Shared reason/bar summary, never per tick.
            attempts = self.attempts()
            first = attempts['last_skip_detail']
            self.assertEqual(first['reason'],'position_slots_full')
            self.assertEqual(first['reserved_slots'],4)
            self.assertEqual(first['equity'],100.)
            self.assertEqual(first['slot_locks'],locks)
            self.assertFalse(first['quantity_preparation_attempted'])
            self.assertEqual(attempts['registered'],0)
            self.assertEqual(self.trade.ledger.state,before)
            # A new condition is recorded; seeing the first condition again
            # reuses its original evidence rather than making unbounded logs.
            self.trade.ledger.state['dual_slot_locks'] = {}
            self.trade.ledger.state['realized_balance'] = 1.
            self.h.event()
            self.assertEqual(summary_count(),2)
            failed = self.attempts()['last_skip_detail']
            self.assertEqual(failed['reason'],'filled_plus_entry_gross_cap')
            self.assertEqual(failed['requested_notional'],.5)
            self.assertGreater(failed['requested_gross'],failed['available_gross'])
            self.trade.ledger.state['dual_slot_locks'] = {str(i):self.h.case.now+60 for i in range(4)}
            self.h.event()
            self.assertEqual(summary_count(),2)
            self.assertEqual(self.attempts()['last_skip_detail'],first)
            self.assertEqual(len(self.attempts()['reservation_rejections']),2)
        self.assertFalse(self.h.batches)
        self.assertEqual(self.attempts('NEW')['last_skip_detail']['strategy_leg'],'NEW')
        self.assertIsNone(self.attempts(bar=self.h.case.bar-180000)['last_skip_detail'])
        self.assertIsNone(self.attempts(session='other')['last_skip_detail'])
        self.trade.step(now=self.h.case.now)
        feedback = json.loads(cfg.EXECUTION_FEEDBACK_FILE.read_text(encoding='utf-8'))
        detail = self.attempts()['last_skip_detail']
        feedback['session_entry_stats']['recent_unfilled_entries'] = [dict(self.entry(),
            entry_available_ms=self.h.case.bar+180000,signal_active=False,
            unfilled_reason='local_not_sent',order_attempts=self.attempts())]
        text = TradeTerminalView()._format(feedback)
        self.assertIn('4个持仓名额已被实际持仓或退出锁占满',text)
        self.assertIn('该原因首次拦截快照=',text)
        self.assertIn('持仓及退出锁=4/4',text)
        self.assertIn('普通挂单=0/8',text)
        self.assertIn('补挂单=0/3',text)
        self.assertIn('退出槽位锁',text)
        self.assertEqual(detail['checked_at_epoch'],first['checked_at_epoch'])

    def test_existing_order_rechecks_do_not_create_false_reservation_rejections(self):
        self.h.event()
        for _ in range(10):
            self.h.event()
        for leg in ('NEW','BASE'):
            attempts = self.attempts(leg)
            self.assertEqual((attempts['registered'],attempts['sent']),(1,1))
            self.assertIsNone(attempts['last_skip'])
            self.assertIsNone(attempts['last_skip_detail'])
        self.assertEqual(len(self.h.batches),1)

    def test_cross_bar_rejection_keeps_exact_previous_leg_identity(self):
        self.h.event()
        new_cid = self.h.fill('NEW')
        base_cid = next(cid for cid,r in self.trade.tracked.items() if r['strategy_leg']=='BASE')
        self.h.case.now += 15
        self.trade._cancel_entry(base_cid,'test_base_unfilled')
        old_bar = self.h.case.bar
        self.h.case.bar += 180000
        self.h.case.now = self.h.case.bar/1000+1
        self.h.publish()
        self.h.event()
        for leg in ('NEW','BASE'):
            detail = self.attempts(leg)['last_skip_detail']
            self.assertEqual(detail['reason'],'cross_bar_same_symbol')
            self.assertEqual(detail['occupied_legs'][0]['entry_bar_open_ms'],old_bar)
            self.assertEqual(detail['occupied_legs'][0]['client_order_id'],new_cid)
            self.assertEqual(detail['occupied_legs'][0]['strategy_leg'],'NEW')
            self.assertEqual(detail['reserved_slots'],1)
            self.assertTrue(detail['occupied_legs'][0]['position'])
        self.assertEqual(len(self.h.batches),1)

    def test_failed_precision_shows_actual_preparation_error_without_allocating_cid(self):
        self.trade.client.prepare_limit = Mock(return_value=dict(ok=False,reason='missing price filter'))
        with patch('v9711_live.execution.dual_trade.LOG.info'):
            self.h.event()
        detail = self.attempts()['last_skip_detail']
        self.assertEqual(detail['reason'],'precision_or_minimum')
        self.assertTrue(detail['quantity_preparation_attempted'])
        self.assertEqual(detail['check_detail']['detail'],'missing price filter')
        self.assertEqual(detail['requested_notional'],50.)
        self.assertFalse(self.trade.tracked)
        self.assertFalse(self.trade.ledger.intents)

    def test_snapshot_does_not_alias_book_or_feedback_consumers(self):
        self.trade.ledger.state['dual_slot_locks'] = {str(i):self.h.case.now+30 for i in range(4)}
        self.h.event()
        data = self.attempts()
        data['last_skip_detail']['slot_locks'].clear()
        data['reservation_rejections'][0]['reason'] = 'corrupted consumer'
        self.assertEqual(len(self.attempts()['last_skip_detail']['slot_locks']),4)
        self.assertEqual(self.attempts()['reservation_rejections'][0]['reason'],'position_slots_full')

    def test_non_order_admission_history_is_per_source_unless_debug_is_requested(self):
        import time
        self.trade._load_dual_signal(self.h.case.now)
        history=self.trade.market.quote_history
        history.set_limits({'N0USDT':dict(limit_price=1.)})
        nano=time.monotonic_ns()
        for i in range(120):
            history.add(Tick('N0USDT','1.01',int(self.h.case.now*1000),nano+i,1,1,
                source=('tick','bid0','bookTicker')[i%3],receive_seq=i))
        with patch('v9711_live.execution.dual_trade.LOG.isEnabledFor',return_value=False):
            self.trade._record_dual_admission_failure('N0USDT','test_compact')
        detail=self.attempts()['last_skip_detail']
        self.assertEqual(detail['quote_history_scope'],'latest_per_source')
        self.assertEqual(len(detail['quote_history']),3)
        self.assertEqual({row['source'] for row in detail['quote_history']},{'tick','bid0','bookTicker'})
        with patch('v9711_live.execution.dual_trade.LOG.isEnabledFor',return_value=True), \
             patch('v9711_live.execution.dual_trade.LOG.debug'):
            self.trade._record_dual_admission_failure('N0USDT','test_debug')
        detail=self.attempts()['last_skip_detail']
        self.assertEqual(detail['quote_history_scope'],'full_window')
        self.assertEqual(len(detail['quote_history']),96)
        self.assertFalse(self.trade.tracked)
