import json
import unittest
from unittest.mock import Mock

from v9711_live.execution.reservation_log import ReservationLog


class ReservationLogTests(unittest.TestCase):
    def setUp(self):
        self.logger = Mock()
        self.logger.isEnabledFor.return_value = False
        self.log = ReservationLog(self.logger)

    def evidence(self, index, *, bar=180000, session='session', reason='pending_groups_full'):
        return dict(signal_session_id=session,order_bar_open_ms=bar,reason=reason,
            symbol=f'N{index}USDT',strategy_leg='NEW' if index%2 else 'BASE',
            reserved_slots=0,slot_cap=4,pending_groups=8,pending_group_cap=8,
            pending_order_legs=16,follow_orders=0,follow_order_cap=3,
            gross_exposure=0.,gross_cap=46.7,occupied_legs=[{'detail':'x'*1000}]*16)

    def last_summary(self):
        return json.loads(self.logger.info.call_args.args[1])

    def test_six_hundred_first_rejections_share_bounded_summary_and_keep_leg_count(self):
        for index in range(600):
            self.log.record(self.evidence(index),now=100.)
        self.assertEqual(self.logger.info.call_count,1)
        self.log.flush(now=129.,session='session',bar_ms=180000)
        self.assertEqual(self.logger.info.call_count,1)
        self.log.flush(now=130.,session='session',bar_ms=180000)
        self.assertEqual(self.logger.info.call_count,2)
        result = self.last_summary()
        self.assertEqual((result['rejected_plan_legs'],result['new_plan_legs']),(600,599))
        self.assertEqual(len(result['samples']),6)
        self.assertEqual(result['gross_exposure'],0.)
        self.assertNotIn('occupied_legs',result)
        self.assertLess(len(self.logger.info.call_args.args[1]),800)
        self.logger.debug.assert_not_called()

    def test_bar_change_flushes_remaining_count_once_and_removes_old_bucket(self):
        for index in range(4):self.log.record(self.evidence(index),now=100.)
        self.log.flush(now=101.,session='session',bar_ms=360000)
        self.assertEqual(self.last_summary()['rejected_plan_legs'],4)
        self.assertFalse(self.log.buckets)
        self.log.flush(now=102.,session='session',bar_ms=360000)
        self.assertEqual(self.logger.info.call_count,2)

    def test_reasons_sessions_and_bars_do_not_merge_and_memory_is_bounded(self):
        self.log = ReservationLog(self.logger,capacity=2)
        self.log.record(self.evidence(0),now=100.)
        self.log.record(self.evidence(1,reason='position_slots_full'),now=100.)
        self.log.record(self.evidence(2,session='other'),now=100.)
        self.assertEqual(len(self.log.buckets),2)
        self.assertEqual(self.logger.info.call_count,3)

    def test_debug_explicitly_retains_full_first_snapshot(self):
        self.logger.isEnabledFor.return_value = True
        self.log.record(self.evidence(1),now=100.)
        detail = json.loads(self.logger.debug.call_args.args[1])
        self.assertEqual(len(detail['occupied_legs']),16)

    def test_info_admission_log_is_compact_without_mutating_full_evidence(self):
        evidence=self.evidence(1)
        evidence.update(stage='admission',quote_history=[dict(source='bookTicker',price='1.01',
            event_time_ms=10,exchange_time_ms=9,receive_time_epoch_ms=11,
            unused='x'*4000) for _ in range(96)])
        self.log.record(evidence,now=100.)
        summary=self.last_summary()
        self.assertNotIn('quote_history',summary)
        self.assertEqual(summary['last_quote']['event_time_ms'],10)
        self.assertLess(len(self.logger.info.call_args.args[1]),1000)
        self.assertEqual(len(evidence['quote_history']),96)


if __name__=='__main__':unittest.main()
