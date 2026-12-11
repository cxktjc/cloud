"""Reader scheduling stalls pause new risk without erasing still-valid resting plans."""
from copy import deepcopy
import threading
import time
import unittest
from unittest.mock import Mock

from tests import test_dual_capacity_follow as fixtures
from v9711_live.execution.background_signal import BackgroundSignal
from v9711_live.execution.dual_gate import check_dual_gate
from v9711_live.execution.submit_errors import EntrySendGateRejection


class DualReaderRetentionTests(unittest.TestCase):
    def setUp(self):
        self.h=fixtures.DualCapacityFollowTests('test_follow_quantity_is_fixed_and_withdrawal_cancels_original_identity')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade=self.h.trade
        self.target=self.h.target()
        self.h.publish([self.target])
        self.h.feedback()
        self.cid,self.original=next(iter(self.trade.tracked.items()))
        self.original=deepcopy(self.original)

    def stale(self):
        reader=BackgroundSignal.__new__(BackgroundSignal)
        reader._lock=threading.Lock()
        reader._stop=threading.Event()
        reader._max_age=.1
        reader._published=deepcopy(self.h.h.payload),123,time.monotonic()-.101
        reader.revision=123
        reader._thread=Mock()
        self.trade._desired_reader=self.trade._signal_reader=reader
        return reader

    def test_stale_reader_retains_exact_order_and_blocks_queued_send(self):
        self.stale()
        self.h.feedback()
        self.assertTrue(self.trade._dual_retention_only)
        self.assertEqual(self.trade._io_signal[1],'signal_reader_stale')
        self.assertIn(self.cid,self.trade.tracked)
        self.assertEqual(self.trade.tracked[self.cid]['qty'],self.original['qty'])
        self.assertEqual(len(self.h.singles),1)
        self.trade.client.cancel.assert_not_called()
        with self.assertRaises(EntrySendGateRejection):
            check_dual_gate(self.trade.client.entry_gate,self.original['symbol'],self.cid,
                           self.original['order_bar_open_ms'],now=self.h.h.case.now)

    def test_stale_reader_does_not_register_another_follow(self):
        self.h.publish([self.target,self.h.target('AUSDT')])
        self.trade._load_dual_signal(self.h.h.case.now)
        self.stale()
        self.h.feedback()
        self.assertEqual(list(self.trade.tracked),[self.cid])
        self.assertEqual(len(self.h.singles),1)

    def test_resting_ordinary_pair_is_retained_with_original_quantities(self):
        self.h.publish([self.target],('N1USDT',))
        self.trade._load_dual_signal(self.h.h.case.now)  # Owner consumes Signal before subscribing N1.
        self.h.h.event('N1USDT')
        pair={cid:deepcopy(row) for cid,row in self.trade.tracked.items() if row['symbol']=='N1USDT'}
        self.assertEqual(len(pair),2)
        self.stale()
        self.h.feedback()
        self.assertTrue(set(pair)<=self.trade.tracked.keys())
        self.assertEqual({cid:self.trade.tracked[cid]['qty'] for cid in pair},
                         {cid:row['qty'] for cid,row in pair.items()})
        self.trade.client.cancel.assert_not_called()

    def test_ordinary_bar_expiry_still_cancels_retained_pair(self):
        self.h.h.case.now=self.h.h.case.bar/1000+179.5
        self.h.publish([self.target],('N1USDT',))
        self.trade._load_dual_signal(self.h.h.case.now)
        self.h.h.event('N1USDT')
        pair=[cid for cid,row in self.trade.tracked.items() if row['symbol']=='N1USDT']
        self.assertEqual(len(pair),2)
        self.stale()
        self.h.h.case.now+=.7
        self.h.feedback()
        self.assertTrue(self.trade._dual_retention_only)  # File TTL has not expired.
        self.assertFalse(set(pair) & self.trade.tracked.keys())
        self.assertEqual(len(self.h.h.cancel_batches),1)
        self.assertEqual(self.h.h.cancel_batches[0][0],'N1USDT')
        self.assertEqual(set(self.h.h.cancel_batches[0][1]),set(pair))
        for cid in pair:
            self.assertFalse(self.trade.ledger.owns_client(cid))
            self.assertEqual(self.trade.session_entries.timings.order(cid)['cancel_reason'],'order_bar_expired')

    def test_unchanged_stall_logs_once_then_fresh_read_recovers_without_resend(self):
        reader=self.stale()
        with self.assertLogs('v9711.dual.trade',level='WARNING') as captured:
            for _ in range(10):
                self.trade._load_dual_signal(self.h.h.case.now)
        self.assertEqual(len(captured.output),1)
        reader._published=deepcopy(self.h.h.payload),123,time.monotonic()
        self.h.feedback()
        self.assertFalse(self.trade._dual_retention_only)
        self.assertEqual(self.trade._io_signal[1],'valid')
        self.assertIn(self.cid,self.trade.tracked)
        self.trade.client.cancel.assert_not_called()
        self.assertEqual(len(self.h.singles),1)

    def test_original_file_ttl_still_cancels_when_reader_stays_stale(self):
        self.stale()
        self.h.feedback()
        self.h.h.case.now=self.h.h.payload['expires_at_epoch']+.001
        self.h.feedback()
        self.assertNotIn(self.cid,self.trade.tracked)
        self.assertIsNone(self.trade._dual_last_valid_signal)

    def test_newer_unconsumed_publication_is_loaded_after_stall_recovers(self):
        self.h.publish([self.target],('N1USDT',))
        self.trade._load_dual_signal(self.h.h.case.now)
        consumed_revision=self.trade._dual_last_signal_revision
        original_price=self.trade._dual_templates['N1USDT']['NEW']['limit_price']
        newer=deepcopy(self.h.h.payload)
        for row in newer['candidate_templates']:
            if row['symbol']=='N1USDT' and row['strategy_leg']=='NEW':
                row['limit_price']=original_price*.99
        reader=self.stale()
        reader._published=newer,consumed_revision+1,time.monotonic()-.101
        self.trade._load_dual_signal(self.h.h.case.now)
        self.assertEqual(self.trade._dual_last_signal_revision,consumed_revision)
        self.assertEqual(self.trade._dual_templates['N1USDT']['NEW']['limit_price'],original_price)
        reader._published=newer,consumed_revision+1,time.monotonic()
        self.trade._load_dual_signal(self.h.h.case.now)
        self.assertEqual(self.trade._io_signal[1],'valid')
        self.assertEqual(self.trade._dual_last_signal_revision,consumed_revision+1)
        self.assertEqual(self.trade._dual_templates['N1USDT']['NEW']['limit_price'],original_price*.99)

    def test_leg_deadline_cancels_even_with_unexpired_retained_file(self):
        due=self.h.h.case.now+.5
        self.trade.tracked[self.cid]['exit_due_epoch']=due
        self.stale()
        self.h.h.case.now=due+.1
        self.h.feedback()
        self.assertNotIn(self.cid,self.trade.tracked)
        self.assertEqual(self.trade.session_entries.timings.order(self.cid)['cancel_reason'],'signal_follow_due')

    def test_real_source_failure_invalidates_cache_before_later_stall(self):
        reader=self.stale()
        reader._published=None,124,time.monotonic()
        self.h.feedback()
        self.assertTrue(self.trade.tracked[self.cid]['cancel_requested'])
        self.h.h.case.now += 15
        self.h.feedback()
        self.assertNotIn(self.cid,self.trade.tracked)
        self.assertIsNone(self.trade._dual_last_valid_signal)
        reader._published=deepcopy(self.h.h.payload),123,time.monotonic()-.101
        self.trade._load_dual_signal(self.h.h.case.now)
        self.assertEqual(self.trade._io_signal[1],'invalid_dual_signal')

    def test_atomic_read_race_preserves_orders_but_still_pauses_new_sends(self):
        reader=self.stale()
        reader._published=None,124,time.monotonic(),'local JSON changed during read; retrying'
        self.h.feedback()
        self.assertEqual(reader.last_read_status,'source_changing')
        self.assertFalse(reader.healthy())
        self.assertEqual(self.trade._io_signal[1],'signal_source_changing')
        self.assertIn(self.cid,self.trade.tracked)
        self.trade.client.cancel.assert_not_called()
        self.assertFalse(self.trade.client.entry_gate['ready'])

    def test_explicit_not_ready_still_revokes_resting_target(self):
        reader=self.stale()
        payload=deepcopy(self.h.h.payload)
        payload['signal_ready']=False
        reader._published=payload,124,time.monotonic()
        self.h.feedback()
        self.assertTrue(self.trade.tracked[self.cid]['cancel_requested'])
        self.h.h.case.now += 15
        reader._published=payload,124,time.monotonic()
        self.h.feedback()
        self.assertNotIn(self.cid,self.trade.tracked)
        self.assertIsNone(self.trade._dual_last_valid_signal)
        self.assertEqual(self.trade.session_entries.timings.order(self.cid)['cancel_reason'],'dual_signal_not_ready')

    def test_position_cap_still_cancels_during_reader_stall(self):
        self.stale()
        self.trade.ledger.state['dual_slot_locks']={str(i):self.h.h.case.now+10 for i in range(4)}
        self.h.feedback()
        self.assertNotIn(self.cid,self.trade.tracked)
        self.assertEqual(self.trade.session_entries.timings.order(self.cid)['cancel_reason'],'position_cap_reached')
        self.assertFalse(self.h.h.closes)


if __name__=='__main__':unittest.main()
