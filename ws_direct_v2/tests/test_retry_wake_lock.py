"""A rejection wake cannot be hidden by a pre-lock equal-price decision."""
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from v9711_live.execution.ws_market import DualMarket


class RetryWakeLockTests(unittest.TestCase):
    def test_equal_tick_waiting_for_cache_observes_rejection_wake(self):
        with tempfile.TemporaryDirectory() as directory:
            market = DualMarket(['XUSDT'], Path(directory)/'unused.json')
            market.coalesce_equal_trades = True
            market.group_connected(1)
            market.book.group_connected(1)
            stamp = int(time.time()*1000)
            market.update('XUSDT', '1', stamp)
            while not market.events.empty():
                event = market.events.get_nowait()
                market.decide(event, lambda _: None)
                market.events.task_done()
            original = market.latest_ingress['XUSDT']
            requested = threading.Event()
            errors = []
            cache_lock = market._lock
            class ObservedLock:
                def __enter__(self):
                    if threading.current_thread().name == 'retry-cache-receiver':
                        requested.set()
                    return cache_lock.__enter__()
                def __exit__(self, *args):
                    return cache_lock.__exit__(*args)
            market._lock = ObservedLock()
            def receive():
                try:
                    market.update('XUSDT', '1', stamp)
                except BaseException as exc:
                    errors.append(exc)
            # Freeze a one-millisecond gap so the equal-trade coalescer is
            # eligible independently of scheduler/test-machine speed.
            with patch('time.monotonic_ns', return_value=original.received_ns+1_000_000):
                with market._lock:
                    receiver = threading.Thread(target=receive, name='retry-cache-receiver')
                    receiver.start()
                    self.assertTrue(requested.wait(1.))
                    market.reject_entry_quotes('XUSDT', {'tick': original.receive_seq, 'bid0': 0})
                    self.assertTrue(market.events.empty())
                receiver.join(1.)
            self.assertFalse(receiver.is_alive())
            self.assertFalse(errors, errors)
            self.assertEqual(market.events.qsize(), 1,
                'new quote was coalesced using a retry flag read before the cache lock')
            event = market.events.get_nowait()
            self.assertGreater(event.receive_seq, original.receive_seq)
            market.decide(event, lambda _: None)
            market.events.task_done()
            self.assertEqual(market.events.unfinished_tasks, 0)
