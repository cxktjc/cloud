"""Frozen metric clocks must not acquire the feedback file's publication age."""
from types import SimpleNamespace
import threading
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from collectors.ws_diagnostics import ConnectionDiagnostics
from scripts.inspect_market_ingress import inspect
from v9711_live.execution.ws_market import DualMarket


class SnapshotClockTests(unittest.TestCase):
    def test_frame_age_uses_monotonic_snapshot_clock_and_is_independent_of_file_read_time(self):
        diagnostic=ConnectionDiagnostics('bookTicker',1,'offline',True,1,SimpleNamespace())
        diagnostic.last_wire_ns=diagnostic.anchor_ns+1_000_000
        with patch('collectors.ws_diagnostics.time.monotonic_ns',return_value=diagnostic.anchor_ns+8_000_000):
            connection=diagnostic.snapshot()
        self.assertEqual(connection['last_wire_age_ms'],7.)
        feedback=dict(updated_at_epoch=100.,ws_direct=dict(connections=[connection],
            depth_relay=dict(channels=[dict(stream_buffer_bytes=223747,transport_reading=False)])))
        first,second=inspect(feedback,102.8),inspect(feedback,105.8)
        self.assertEqual(first['feedback_age_ms'],2800.)
        self.assertEqual(second['feedback_age_ms'],5800.)
        self.assertEqual(first['ws_connections'],second['ws_connections'])
        self.assertEqual(first['ws_connections'][0]['last_wire_age_ms'],7.)
        self.assertEqual(first['relay_channels'][0]['stream_buffer_bytes'],223747)
        self.assertIsNone(first['ws_connections'][0]['pending_frames'])

    def test_old_feedback_without_snapshot_clock_does_not_guess_live_frame_age(self):
        feedback=dict(entry_diagnostics=dict(ws_direct=dict(connections=[dict(last_wire_received=1.)])))
        row=inspect(feedback,100.)
        self.assertIsNone(row['feedback_age_ms'])
        self.assertIsNone(row['ws_connections'][0]['last_wire_age_ms'])

    def test_summary_keeps_backlog_freshness_and_misses_without_socket_dump(self):
        feedback = dict(updated_at_epoch=10., session_entry_stats=dict(
            signal_entries=109,trade_filled_entries=72,unfilled_entries=37),
            ws_direct=dict(runtime=dict(build='test'),queue=25,queue_peak=8192,
                ingress_stalls=[dict(source='bid0',stage='cache',lock_wait_ms=20.,received_epoch_ms=i)
                                for i in reversed(range(10))],
                overflow=72,overload_discarded=67308,owner_work=dict(maintenance=dict(p95_ms=137.)),
                entry_latency=dict(p95_ms=112.,max_ms=210.),
                depth_relay=dict(active_shards=[0,1],forward_ms_p99=108857.,last_accepted_age_ms=19076.)))
        first,second = inspect(feedback,11.,summary=True),inspect(feedback,15.,summary=True)
        self.assertNotIn('ws_connections',first)
        self.assertNotIn('relay_channels',first)
        self.assertEqual(first['queue_pressure']['overload_discarded'],67308)
        self.assertEqual(first['entries']['unfilled_entries'],37)
        self.assertEqual(first['quote_to_send']['p95_ms'],112.)
        self.assertEqual(first['relay_freshness']['last_accepted_age_ms'],19076.)
        self.assertEqual(first['owner_work'],second['owner_work'])
        self.assertEqual([row['received_epoch_ms'] for row in first['ingress_stalls']],list(range(4,10)))
        self.assertEqual(first['ingress_stalls'][-1]['lock_wait_ms'],20.)
        self.assertEqual(second['feedback_age_ms'],5000.)

    def test_receiver_stack_captures_blocked_thread_code_locations_without_locals(self):
        entered,release=threading.Event(),threading.Event()
        def blocked_ingress_for_test():
            entered.set()
            release.wait(2.)
        thread=threading.Thread(name='direct-market-ws',target=blocked_ingress_for_test)
        with tempfile.TemporaryDirectory() as directory:
            market=DualMarket(['XUSDT'],Path(directory)/'unused.json',book_source='relay',
                relay_options=dict(host='127.0.0.1',port=0,secret=b'offline-snapshot-secret-32-bytes!!',shards=1))
            market._threads.append(thread)
            thread.start()
            try:
                self.assertTrue(entered.wait(1.))
                snapshot=market.depth_relay.receiver_stack()
                self.assertEqual(snapshot['thread_id'],thread.ident)
                self.assertIn('blocked_ingress_for_test',{r['function'] for r in snapshot['frames']})
                self.assertTrue(all(set(row)=={'file','function','line'} for row in snapshot['frames']))
                with patch.object(market.depth_relay,'receiver_stack') as capture:
                    market.depth_relay.metrics()  # No backpressure: no stack work.
                    capture.assert_not_called()
            finally:
                release.set()
                thread.join(2.)
            self.assertFalse(thread.is_alive())
