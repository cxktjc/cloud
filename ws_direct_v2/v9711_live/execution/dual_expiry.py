"""Ordinary 3m expiry only: exact same-symbol batches, no ordinary quiet period."""
from contextlib import contextmanager
import logging

LOG = logging.getLogger('v9711.dual.trade')


class DualExpiryCancelMixin:
    @contextmanager
    def entry_cancel_plan(self):
        # Async mode collects on the existing scheduler under its hold lock.
        # Explicit synchronous/once mode gets the same batching without threads.
        if self._network_io is not None or not self._dual_active:
            with super().entry_cancel_plan():
                yield
            return
        outer = getattr(self, '_sync_expiry_cancel_plan', None) is None
        if outer:
            self._sync_expiry_cancel_plan = {}
        try:
            with super().entry_cancel_plan():
                yield
        finally:
            if outer:
                requests, self._sync_expiry_cancel_plan = self._sync_expiry_cancel_plan, None
                self._flush_sync_expiry_cancels(list(requests.values()))

    def _send_expiry_cancel_batch(self, requests):
        # Worker-safe: only immutable requests, timings and exchange adapter.
        for request in requests:
            self.session_entries.timings.mark(request['client_order_id'], 'cancel_send')
        LOG.info('dual expiry cancel batch symbol=%s members=%d cids=%s',
                 requests[0]['symbol'], len(requests), ','.join(r['client_order_id'] for r in requests))
        return self.client.cancel_batch(requests)

    def _queue_sync_expiry_cancel(self, request):
        buffer = getattr(self, '_sync_expiry_cancel_plan', None)
        if buffer is None:
            self._flush_sync_expiry_cancels([request])
        else:
            buffer[request['client_order_id']] = request

    def _flush_sync_expiry_cancels(self, requests):
        groups = {}
        for request in sorted(requests, key=lambda r: (r['rotation_retiring'], r['symbol'])):
            cid = request['client_order_id']
            row = self.tracked.get(cid)
            if row is None or row.get('order_id') != request.get('order_id'):
                continue
            groups.setdefault(request['symbol'], []).append(request)
        for group in groups.values():
            for start in range(0, len(group), 10):
                batch = group[start:start+10]
                try:
                    values = self._send_expiry_cancel_batch(batch)
                except Exception as exc:
                    values = {r['client_order_id']: (None, exc) for r in batch}
                for request in batch:
                    cid = request['client_order_id']
                    value, error = values.get(cid, (None, RuntimeError('batch cancel outcome missing')))
                    self._complete_entry_cancel(cid, value, error)

    def _complete_entry_cancel(self, cid, value, error):
        if isinstance(value, dict) and value.get('_cancel_not_sent'):
            return
        if error is None and isinstance(value, dict):
            self._entry_result(cid, value)
        elif error:
            LOG.warning('dual exact cancel pending cid=%s error=%s', cid, error)
