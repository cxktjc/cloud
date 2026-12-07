import logging
import queue
import threading
import unittest
from v9711_live.execution.async_logs import _BoundedQueueHandler, _DrainingQueueListener


class AsyncTradeLogTests(unittest.TestCase):
    def test_full_queue_applies_backpressure_without_dropping_records(self):
        records = queue.Queue(maxsize=1)
        handler = _BoundedQueueHandler(records)
        first = logging.LogRecord('test', logging.INFO, __file__, 1, 'first', (), None)
        second = logging.LogRecord('test', logging.ERROR, __file__, 2, 'second', (), None)
        handler.enqueue(first)
        completed = threading.Event()
        producer = threading.Thread(target=lambda: (handler.enqueue(second), completed.set()))
        producer.start()

        self.assertFalse(completed.wait(.05))
        self.assertEqual(records.qsize(), 1)
        self.assertIs(records.get_nowait(), first)
        self.assertTrue(completed.wait(1.))
        producer.join(1.)
        self.assertFalse(producer.is_alive())
        self.assertIs(records.get_nowait(), second)

    def test_listener_sentinel_waits_for_space_in_bounded_queue(self):
        records = queue.Queue(maxsize=1)
        listener = _DrainingQueueListener(records)
        consumed = []
        listener._thread = threading.Thread(target=lambda: consumed.append(records.get()), daemon=True)
        listener._thread.start()
        records.put(logging.LogRecord('test', logging.INFO, __file__, 1, 'queued', (), None))

        listener.enqueue_sentinel()

        listener._thread.join(1.)
        self.assertFalse(listener._thread.is_alive())
        self.assertEqual(records.qsize(), 1)
        self.assertEqual(consumed[0].msg, 'queued')
        self.assertIs(records.get_nowait(), listener._sentinel)


if __name__ == '__main__':
    unittest.main()
