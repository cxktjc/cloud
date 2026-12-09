"""Real owner paths: queue rebuilds, exact cancel history and absent orders."""
from copy import deepcopy
from unittest.mock import Mock
import unittest

from tests import test_dual_capacity_follow as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.entry_diagnostics import unfilled_diagnosis
from v9711_live.execution.submit_errors import EntrySendGateRejection
from v9711_live.execution.ws_market import Tick
from v9711_live.execution.terminal import TradeTerminalView


class DualQueueAuditTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualCapacityFollowTests('test_follow_quantity_is_fixed_and_withdrawal_cancels_original_identity')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade

    def test_unchanged_policy_keeps_backlog_buckets_but_changed_limits_reclassify(self):
        now = self.h.h.case.now
        self.trade._load_dual_signal(now)
        queue = self.trade.market.events
        with queue.mutex:
            queue.queue.clear()
            queue._length = 0
            queue._fifo.clear(); queue._urgent.clear(); queue._crossings.clear()
        for price in ('1.01', '1.04', '1.00'):
            queue.put_nowait(Tick('N0USDT',price,int(now*1000),1,1,0))
        mapping = queue._templates
        bucket = queue.queue['N0USDT'][0]
        for _ in range(20):
            self.trade._load_dual_signal(now)
        self.assertIs(queue._templates,mapping)
        self.assertIs(queue.queue['N0USDT'][0],bucket)
        self.assertEqual([row[2] for row in bucket],[1,0,2])
        payload=deepcopy(self.h.h.payload)
        payload['generated_at_epoch']-=.001
        atomic_write_json(cfg.DESIRED_FILE,payload)
        self.trade._load_dual_signal(now)
        self.assertIs(queue._templates,mapping)  # Heartbeats still validate TTL, without new limits.
        payload['candidate_templates'][0]['limit_price']=.9
        atomic_write_json(cfg.DESIRED_FILE,payload)
        self.trade._load_dual_signal(now)
        self.assertIsNot(queue._templates,mapping)
        self.assertAlmostEqual(queue._limits['N0USDT'],.995)
        self.assertEqual([row[2] for row in queue.queue['N0USDT'][0]],[1,0,1])

    def test_follow_policy_expires_and_owned_watch_still_updates(self):
        target=self.h.target()
        self.h.publish([target])
        now=self.h.h.case.now
        self.trade._load_dual_signal(now)
        queue=self.trade.market.events
        self.assertIn(target['symbol'],queue._limits)
        self.h.feedback()
        self.trade._load_dual_signal(now)
        self.assertIn(target['symbol'],queue._watched)
        self.h.h.payload.update(generated_at_epoch=target['exit_due_epoch'],expires_at_epoch=target['exit_due_epoch']+30)
        atomic_write_json(cfg.DESIRED_FILE,self.h.h.payload)
        self.trade._load_dual_signal(target['exit_due_epoch'])
        self.assertNotIn(target['symbol'],queue._limits)
        self.assertIn(target['symbol'],queue._watched)

    def test_not_ready_reuses_empty_policy_and_same_payload_recovers(self):
        now=self.h.h.case.now
        self.trade._load_dual_signal(now)
        payload=deepcopy(self.h.h.payload)
        payload['signal_ready']=False
        atomic_write_json(cfg.DESIRED_FILE,payload)
        self.trade._load_dual_signal(now)
        queue=self.trade.market.events
        empty=queue._templates
        self.assertFalse(empty)
        for _ in range(10):
            self.trade._load_dual_signal(now)
        self.assertIs(queue._templates,empty)
        payload['signal_ready']=True
        atomic_write_json(cfg.DESIRED_FILE,payload)
        self.trade._load_dual_signal(now)
        self.assertIn('N0USDT',queue._limits)

    def test_cancel_retries_keep_first_reason_and_log_once(self):
        self.h.h.event()
        cid=next(iter(self.trade.tracked))
        self.trade.client.cancel=Mock(side_effect=TimeoutError('lost cancel reply'))
        with self.assertLogs('v9711.dual.trade',level='INFO') as logs:
            self.trade._cancel_entry(cid,'order_bar_expired')
            self.h.h.case.now += 6
            self.trade._cancel_entry(cid,'dual_signal_invalid')
        self.assertEqual(sum('cancel requested' in line for line in logs.output),1)
        timing=self.trade.session_entries.timings.order(cid)
        self.assertEqual(timing['cancel_reason'],'order_bar_expired')
        self.assertIn('cancel_requested_epoch_ms',timing)
        self.assertEqual(self.trade.client.cancel.call_count,1)  # Sync fallback sends one due cancel.
        self.assertIn(cid,self.trade.tracked)  # Unknown cancel fate keeps exact identity reserved.
        self.assertTrue(self.trade.tracked[cid]['cancel_requested'])

    def test_confirmed_absence_retains_send_evidence_without_not_sent_claim(self):
        self.h.h.event()
        cid=next(iter(self.trade.tracked))
        before=self.trade.session_entries.timings.order(cid)
        self.trade._entry_complete(cid,None,EntrySendGateRejection('confirmed_absent_before_retry'))
        timing=self.trade.session_entries.timings.order(cid)
        self.assertEqual(timing['send_epoch_ms'],before['send_epoch_ms'])
        self.assertEqual(timing['status'],'CONFIRMED_ABSENT')
        self.assertEqual(unfilled_diagnosis(dict(latest=timing)),'confirmed_absent')
        self.assertNotIn('never sent',timing['submit_error'])
        self.assertNotIn(cid,self.trade.tracked)

    def test_follow_invalid_signal_reason_and_quote_timing(self):
        target=self.h.target()
        self.h.publish([target]);self.h.feedback()
        cid=next(iter(self.trade.tracked))
        timing=self.trade.session_entries.timings.order(cid)
        self.assertEqual(timing['evaluation_source'],'follow_maintenance')
        self.assertIn('received_epoch_ms',timing)
        self.assertIn('quote_to_send',timing['latencies_ms'])
        self.trade._io_signal={},'invalid_dual_signal'
        self.trade._refresh_dual_follow_targets({},'invalid_dual_signal',self.h.h.case.now)
        self.trade._maintain_dual_follows(self.h.h.case.now)
        timing=self.trade.session_entries.timings.order(cid)
        self.assertEqual(timing['cancel_reason'],'dual_signal_invalid')
        self.assertNotIn('cancel_send_epoch_ms',timing)
        self.h.h.case.now += 15
        self.trade._maintain_dual_follows(self.h.h.case.now)
        timing=self.trade.session_entries.timings.order(cid)
        self.assertIn('cancel_send_epoch_ms',timing)
        self.assertIn('terminal_epoch_ms',timing)

    def test_two_follow_attempts_keep_each_identity_and_cancel_times(self):
        target=self.h.target()
        self.h.publish([target]);self.h.feedback()
        first=next(iter(self.trade.tracked))
        self.trade._cancel_entry(first,'position_cap_reached')
        self.h.h.case.now += 6
        self.h.h.event(price=1.01)
        self.trade._maintain_dual_follows(self.h.h.case.now)
        second=next(iter(self.trade.tracked))
        self.assertNotEqual(first,second)
        self.trade._cancel_entry(second,'signal_follow_due')
        attempts=self.trade.session_entries.timings.attempts_for(dict(symbol=target['symbol'],
            entry_bar_open_ms=target['entry_bar_open_ms'],signal_session_id='dual-test',
            position_id=target['position_id'],strategy_leg='NEW'))['follow']
        self.assertEqual(attempts['registered'],2)
        self.assertEqual([r['cancel_reason'] for r in attempts['recent_attempts']],
                         ['position_cap_reached','signal_follow_due'])
        self.assertTrue(all('cancel_requested_epoch_ms' in row and 'terminal_epoch_ms' in row
                            for row in attempts['recent_attempts']))

    def test_dual_panel_displays_restored_cancel_pacing_and_urgent_exception(self):
        feedback=self.h.feedback()
        feedback['network_io']=dict(enabled=True,entry_cancel_pacing=dict(interval_seconds=1.5))
        text=TradeTerminalView()._format(feedback)
        self.assertIn('当前dual按精确CID异步发送',text)
        self.assertIn('前笔返回后间隔1.5s',text)
        self.assertIn('普通单3m到期立即登记、单笔串行发送',text)


if __name__=='__main__':unittest.main()
