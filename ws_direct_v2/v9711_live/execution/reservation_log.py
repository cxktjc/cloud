"""Bounded summaries of first pre-registration failures; no per-tick output."""
from collections import OrderedDict
import json
import logging


class ReservationLog:
    def __init__(self, logger, *, interval=30., capacity=64):
        self.logger = logger
        self.interval, self.capacity = interval, capacity
        self.buckets = OrderedDict()

    def record(self, evidence, *, now):
        key = (evidence['signal_session_id'], evidence['order_bar_open_ms'], evidence['reason'])
        bucket = self.buckets.get(key)
        if bucket is None:
            bucket = self.buckets[key] = dict(count=0, logged=0, samples=[], last_log=None)
        bucket['count'] += 1  # Caller supplies only a plan/leg's first evidence for this reason.
        sample = evidence['symbol']+'['+evidence['strategy_leg']+']'
        if len(bucket['samples']) < 6 and sample not in bucket['samples']:
            bucket['samples'].append(sample)
        bucket['state'] = {field: evidence.get(field) for field in (
            'reserved_slots', 'slot_cap', 'pending_groups', 'pending_group_cap',
            'pending_order_legs', 'follow_orders', 'follow_order_cap',
            'gross_exposure', 'gross_cap')}
        if evidence.get('stage') == 'admission':
            bucket['state'].update({field:evidence.get(field) for field in
                ('stage','tick','bid0','selected','quote_reason','quote_time_ms','quote_received_ms','rotation')})
            quote_history = evidence.get('quote_history') or []
            if quote_history:
                # Full near-limit histories stay in exact diagnostic evidence
                # and opt-in DEBUG. INFO only needs the most recent clock/price;
                # encoding 24 complete frames here blocks the order owner.
                latest = quote_history[-1]
                bucket['state']['last_quote'] = {field:latest.get(field) for field in (
                    'source','price','event_time_ms','exchange_time_ms','receive_time_epoch_ms')}
        self._emit(key, bucket, now=now)
        if self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug('dual reservation rejected snapshot=%s',
                json.dumps(evidence, ensure_ascii=False, separators=(',', ':'), allow_nan=False))
        while len(self.buckets) > self.capacity:
            old_key, old_bucket = self.buckets.popitem(last=False)
            self._emit(old_key, old_bucket, now=now, force=True)

    def flush(self, *, now, session, bar_ms):
        for key, bucket in list(self.buckets.items()):
            ended = key[:2] != (session, bar_ms)
            self._emit(key, bucket, now=now, force=ended)
            if ended:
                del self.buckets[key]

    def _emit(self, key, bucket, *, now, force=False):
        if bucket['count'] == bucket['logged']:
            return
        if not force and bucket['last_log'] is not None and now-bucket['last_log'] < self.interval:
            return
        session, bar, reason = key
        summary = dict(signal_session_id=session, order_bar_open_ms=bar, reason=reason,
            rejected_plan_legs=bucket['count'], new_plan_legs=bucket['count']-bucket['logged'],
            samples=bucket['samples'], **bucket['state'])
        self.logger.info('dual reservation rejected summary=%s',
            json.dumps(summary, ensure_ascii=False, separators=(',', ':'), allow_nan=False))
        bucket.update(logged=bucket['count'], last_log=now)
