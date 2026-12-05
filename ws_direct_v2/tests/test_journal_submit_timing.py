"""Separate owner preparation from the actual journal queue residence."""
from concurrent.futures import Future
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from v9711_live.execution.client import OwnershipLedger
from v9711_live.execution.durable_writer import Receipt
from v9711_live.execution.entry_timing import EntryTimings
from v9711_live.execution.journal_store import Delta
from v9711_live.execution.nonblocking_io import NetworkTradeMixin
from v9711_live.execution.terminal import entry_timing_lines


class JournalSubmitTimingTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        self.ledger = OwnershipLedger(root/'intents.json', root/'state.json')
        self.ledger.enable_background(incremental=True)
        self.addCleanup(self.ledger.close_background)

    def test_actual_submit_time_excludes_delta_created_before_queueing(self):
        writer = self.ledger._background
        delta = Delta('[[["state","revision"],1]]', frozenset(), submitted_ns=1)
        before_ns, before_ms = time.monotonic_ns(), time.time()*1000
        future = writer.submit(delta)
        after_ns, after_ms = time.monotonic_ns(), time.time()*1000
        receipt = future.result(3)
        self.assertLessEqual(before_ns, receipt.submitted_ns)
        self.assertLessEqual(receipt.submitted_ns, after_ns)
        self.assertLessEqual(before_ms, receipt.submitted_epoch_ms)
        self.assertLessEqual(receipt.submitted_epoch_ms, after_ms)
        self.assertLessEqual(receipt.submitted_ns, receipt.write_started_ns)
        self.assertLessEqual(receipt.write_started_ns, receipt.synced_ns)

    def test_coalesced_transactions_keep_individual_submit_boundaries(self):
        writer = self.ledger._background
        # Hold the queue condition so both are drained in the same commit.
        with writer._condition:
            before_first = time.monotonic_ns()
            first = writer.submit(Delta('[[["state","revision"],1]]', frozenset()))
            between = time.monotonic_ns()
            second = writer.submit(Delta('[[["state","revision"],2]]', frozenset()))
            after_second = time.monotonic_ns()
        first, second = first.result(3), second.result(3)
        self.assertLessEqual(before_first, first.submitted_ns)
        self.assertLessEqual(first.submitted_ns, between)
        self.assertLessEqual(between, second.submitted_ns)
        self.assertLessEqual(second.submitted_ns, after_second)
        self.assertEqual(first.write_started_ns, second.write_started_ns)
        self.assertEqual(first.completed_ns, second.completed_ns)

    def test_worker_exports_submission_boundary_to_details_summary_and_panel(self):
        timings = EntryTimings()
        timings.register('XUSDT', 'cid', dict(limit_price=1., order_bar_open_ms=180000))
        timings.mark_at('cid', 'registered', 1_000_000, 1.)
        future = Future()
        future.set_result(Receipt(frozenset({('XUSDT', 'cid')}),
            completed_ns=9_000_000, completed_epoch_ms=9.,
            write_started_ns=7_000_000, write_started_epoch_ms=7.,
            prepared_ns=8_000_000, written_ns=8_100_000, synced_ns=8_900_000,
            submitted_ns=3_000_000, submitted_epoch_ms=3.))
        owner = SimpleNamespace(ledger=SimpleNamespace(flush_pending=lambda: future),
            _publish_entry_gate=Mock(), _network_io=None,
            session_entries=SimpleNamespace(timings=timings))
        completed = Mock()
        def sent():
            timings.mark_at('cid', 'send', 12_000_000, 12.)
            return 'sent'
        NetworkTradeMixin._run_network(owner, ('entry', 'XUSDT', 'cid'), sent, completed, priority=1)
        completed.assert_called_once_with('sent', None)
        detail = timings.order('cid')
        self.assertEqual(detail['latencies_ms']['registered_to_journal_submitted'], 2.)
        self.assertEqual(detail['latencies_ms']['journal_submitted_to_write_started'], 4.)
        summary = timings.summary()['stages']
        self.assertEqual(summary['registered_to_journal_submitted']['p95_ms'], 2.)
        self.assertEqual(summary['journal_submitted_to_write_started']['p95_ms'], 4.)
        panel = '\n'.join(entry_timing_lines(detail))
        self.assertIn('登记→提交保存=2.000ms 保存队列等待=4.000ms', panel)
        self.assertNotIn('保存排队=', panel)


if __name__ == '__main__':
    unittest.main()
