"""Process-local entry latency evidence; workers never mutate execution ledgers."""
from __future__ import annotations

import threading
import time
import math
import copy
from collections import OrderedDict, deque
from .entry_evidence import EntryEvidence, export_kind, ERROR_FIELDS as _ERROR_FIELDS


class EntryTimings:
    def __init__(self):
        self._lock = threading.RLock()
        self._rows = OrderedDict()
        self.market_watch = {}
        self.range_evidence = None
        self._plans = {}
        self._recent = deque(maxlen=512)
        self._errors = OrderedDict()
        self._skips = OrderedDict()
        self._skip_evidence = {}
        self._summary_cache = None
        self.revision = 0
        self._order_revision = 0  # Skipped candidate reasons do not change send-time percentiles.
        self._skip_plan_versions = OrderedDict()
        self._evidence = EntryEvidence()
        self._evidence_sequence = 0

    def diagnostic_revision(self, entries):
        """Unrelated candidates cannot invalidate old unfilled-entry details."""
        with self._lock:
            return (self._order_revision, tuple(self._skip_plan_versions.get(
                (row['symbol'],row['entry_bar_open_ms'],row['signal_session_id']),0) for row in entries))

    def plan_version(self, symbol, bar, session):
        # Skip records are only changed by the owner, not network workers.
        return self._skip_plan_versions.get((symbol, bar, session))

    def _skip_plan_changed(self, key):
        plan = key[:3]
        self._skip_plan_versions[plan] = self.revision+1
        self._skip_plan_versions.move_to_end(plan)
        while len(self._skip_plan_versions) > 8192:
            self._skip_plan_versions.popitem(last=False)

    def register(self, symbol, cid, row, *, session_id=''):
        context = dict(row.get('_entry_timing_context') or {})
        limit = row.get('submitted_limit_price', row.get('limit_price'))
        def gap(price):
            try:
                price, limit_value = float(price), float(limit)
                if price > 0 and limit_value > 0 and math.isfinite(price) and math.isfinite(limit_value):
                    return (price-limit_value)/limit_value
            except (TypeError, ValueError, OverflowError):
                pass
            return None
        context.update(order_limit_price=limit, signal_limit_price=row.get('limit_price'),
            quote_symbol=symbol, signal_follow=bool(row.get('signal_follow')),
            admission_gap=gap(context.get('admission_price')),
            trigger_gap=gap(context.get('trigger_price')) if context.get('trigger_symbol') == symbol else None)
        with self._lock:
            if cid in self._rows:
                return
            self._evidence_sequence += 1
            self._rows[cid] = dict(context, symbol=symbol, client_order_id=cid,
                **({'strategy_leg': row['strategy_leg']} if row.get('strategy_leg') else {}),
                signal_session_id=str(session_id or ''), position_id=str(row.get('position_id') or ''),
                order_bar_open_ms=int(row.get('order_bar_open_ms') or 0),
                _evidence_sequence=self._evidence_sequence)
            key = (symbol, int(row.get('order_bar_open_ms') or 0), str(session_id or ''))
            self._plans.setdefault(key, deque()).append(cid)
            self._recent.append(cid)
            # The 512-sample panel is not the eviction queue for the 2048-row index.
            if len(self._rows) > 2048:
                _, evicted = self._rows.popitem(last=False)
                self._retire_rows([evicted])
                plan = (evicted['symbol'], evicted['order_bar_open_ms'], evicted['signal_session_id'])
                bucket = self._plans[plan]
                bucket.popleft()  # global oldest is also the oldest of this plan
                if not bucket:
                    del self._plans[plan]
            self.revision += 1
            self._order_revision += 1

    def exchange_order_times(self, cid, result, status):
        # Never substitute cancellation/fill time for original order acceptance.
        with self._lock:
            row = self._rows.get(cid)
            if row is None:
                return
            fields = {}
            for source, target in (('time', 'exchange_created_ms'), ('updateTime', 'exchange_new_update_ms')):
                if target in row or (source == 'updateTime' and status != 'NEW'):
                    continue
                try:
                    ms = int(result.get(source) or 0)
                except (ValueError, TypeError, OverflowError):
                    continue
                if 10**12 <= ms < 10**13:
                    fields[target] = ms
            if fields:
                self.outcome(cid, **fields)

    def watch_order(self, cid):
        with self._lock:
            row = self._rows.get(cid)
            if row is not None:
                symbol = row['symbol']
                self.market_watch[symbol] = (*self.market_watch.get(symbol, ()), (row, {}))

    def finish_watch(self, symbol, cid):
        with self._lock:
            probes = self.market_watch.get(symbol, ())
            kept = []
            for row, minima in probes:
                if row['client_order_id'] != cid:
                    kept.append((row, minima))
                    continue
                self.outcome(cid, execution_minima=[
                    dict(phase=phase, source=source, price=value, received_ms=received, exchange_ms=stamp, event_ms=event)
                    for (phase, source), (value, received, stamp, event) in minima.copy().items()])
            if kept:
                self.market_watch[symbol] = tuple(kept)
            else:
                self.market_watch.pop(symbol, None)

    def mark(self, cid, stage, *, transport=None):
        self.mark_at(cid, stage, time.monotonic_ns(), time.time()*1000, transport=transport)

    def mark_at(self, cid, stage, stamp_ns, epoch_ms, *, transport=None):
        with self._lock:
            row = self._rows.get(cid)
            if row is None or stage+'_epoch_ms' in row:
                return
            row[stage+'_epoch_ms'] = epoch_ms
            row['_'+stage+'_ns'] = stamp_ns
            if transport is not None:
                row['transport'] = transport
            self.revision += 1
            self._order_revision += 1

    def outcome(self, cid, **fields):
        """Thread-safe diagnostics; status/fill updates remain owner-only."""
        with self._lock:
            row = self._rows.get(cid)
            if row is None:
                return
            if 'executed_qty' in fields:
                if float(fields['executed_qty'] or 0) < float(row.get('executed_qty') or 0):
                    fields.pop('status', None)  # A delayed ACK must not rewind newer fill evidence.
                fields['executed_qty'] = max(float(row.get('executed_qty') or 0), float(fields['executed_qty'] or 0))
            if all(row.get(key) == value for key, value in fields.items()):
                return
            row.update(fields, outcome_updated_epoch_ms=time.time()*1000)
            if fields.get('status') == 'REJECTED' and not fields.get('submit_error_category'):
                fields = dict(fields, submit_error_category='exchange_rejected', submit_error='订单状态 REJECTED')
            if fields.get('submit_error_category'):
                # Replace older error evidence, including optional fields such as code.
                for key in ('submit_error_code', 'submit_error_reason'):
                    row.pop(key, None)
                row.update({k: v for k, v in fields.items() if k.startswith('submit_error')})
                row['submit_error_epoch_ms'] = row['outcome_updated_epoch_ms']
                self._errors[cid] = {k: row[k] for k in _ERROR_FIELDS if k in row}
                self._errors.move_to_end(cid)
                if len(self._errors) > 64:
                    self._errors.popitem(last=False)
            if cid in self._errors:
                self._errors[cid].update(current_status=row.get('status'),
                                         executed_qty=row.get('executed_qty'))
            self.revision += 1
            self._order_revision += 1

    def quote_check(self, cid, detail):
        """Worker-only quote audit; no status, fills or execution-ledger writes."""
        fields = {key: detail[key] for key in ('entry_send_check', 'entry_recheck_gap', 'entry_recheck_threshold',
                                                'entry_check_signal_limit', 'entry_recheck_original_ceiling',
                                                'entry_recheck_tolerance')
                  if key in detail}
        if detail.get('entry_quote_policy') == 'distance_rechecked':
            fields.update(entry_recheck_tick_gap=detail.get('entry_tick_gap'),
                          entry_recheck_depth_gap=detail.get('entry_depth_gap'))
        self.outcome(cid, **fields)

    @staticmethod
    def _public(row):
        result = {k: v for k, v in row.items() if not k.startswith('_')}
        edges = (('quote_to_decision', 'received', 'decision'),
                 ('quote_age_at_wake', 'received', 'event_received'),
                 ('queue_wait', 'event_received', 'opportunity_first_owner'
                  if '_opportunity_first_owner_ns' in row else 'dequeued'),
                 ('opportunity_retained_wait', 'opportunity_first_owner', 'opportunity_attempt'),
                 ('opportunity_attempt_to_send', 'opportunity_attempt', 'send'),
                 ('dequeued_to_callbacks_done', 'dequeued', 'callbacks_done'),
                 ('callbacks_done_to_signal_loaded', 'callbacks_done', 'signal_loaded'),
                 ('signal_loaded_to_decision', 'signal_loaded', 'decision'),
                 ('dequeued_to_decision', 'dequeued', 'decision'),
                 ('trigger_to_send', 'event_received', 'send'),
                 ('quote_to_send', 'received', 'send'),
                 ('decision_to_send', 'decision', 'send'),
                 ('decision_to_registered', 'decision', 'registered'),
                 ('registered_to_worker', 'registered', 'worker'),
                 ('worker_to_durable', 'worker', 'durable'),
                 ('registered_to_persisted', 'registered', 'persisted'),
                 ('registered_to_write_started', 'registered', 'write_started'),
                 ('registered_to_journal_submitted', 'registered', 'journal_submitted'),
                 ('journal_submitted_to_write_started', 'journal_submitted', 'write_started'),
                 ('write_started_to_persisted', 'write_started', 'persisted'),
                 ('journal_prepare', 'write_started', 'prepared'),
                 ('journal_write', 'prepared', 'written'),
                 ('journal_sync', 'written', 'synced'),
                 ('journal_receipt', 'synced', 'persisted'),
                 ('persisted_to_durable', 'persisted', 'durable'),
                 ('durable_to_send', 'durable', 'send'),
                 ('durable_to_socket', 'durable', 'socket_entered'),
                 ('socket_wait', 'socket_entered', 'socket_ready'),
                 ('send_guard', 'socket_ready', 'checked'),
                 ('sign_encode', 'checked', 'encoded'),
                 ('encoded_to_send', 'encoded', 'send'),
                 ('worker_to_send', 'worker', 'send'),
                 ('send_to_response', 'send', 'response'),
                 ('response_to_owner', 'response', 'owner_ack'))
        result['latencies_ms'] = {name: round((row['_'+end+'_ns']-row['_'+start+'_ns'])/1e6, 3)
            for name, start, end in edges if '_'+start+'_ns' in row and '_'+end+'_ns' in row
            and row['_'+end+'_ns'] >= row['_'+start+'_ns']}
        return result

    def order(self, cid):
        with self._lock:
            row = self._rows.get(cid)
            return self._public(row) if row else {}

    def received_monotonic_ns(self, cid):
        with self._lock:
            return (self._rows.get(cid) or {}).get('_received_ns')

    def first_for(self, entry):
        with self._lock:
            matches = self._matches(entry)
            _, summary = self._evidence.combined(entry, matches)
            return copy.deepcopy(self._public(summary['_first'])) if summary else {}

    def _matches(self, entry):
        key = (entry['symbol'], entry['entry_bar_open_ms'], entry['signal_session_id'])
        return [self._rows[cid] for cid in self._plans.get(key, ())
                if (not self._rows[cid]['position_id'] or not entry['position_id']
                    or self._rows[cid]['position_id'] == entry['position_id'])
                and (not entry.get('strategy_leg') or self._rows[cid].get('strategy_leg') == entry['strategy_leg'])]

    def attempts_for(self, entry):
        with self._lock:
            matches = self._matches(entry)
            key = entry['symbol'], entry['entry_bar_open_ms'], entry['signal_session_id']
            kinds, summary = self._evidence.combined(entry, matches)
            skip_keys = ((*key,entry['position_id'],entry.get('strategy_leg')),
                         (*key,'',entry.get('strategy_leg')),(*key,entry['position_id']),(*key,''))
            skip_key = next((k for k in skip_keys if k in self._skips),None)
            skip = self._skips.get(skip_key)
            evidence = self._skip_evidence.get(skip_key,{})
            trace = (self.range_evidence(entry['symbol'], plan=key, leg=entry.get('strategy_leg'))
                     if self.range_evidence and not kinds[False] else {})
            return copy.deepcopy(dict(registered=summary.get('registered', 0), sent=summary.get('sent', 0),
                        **({'range_evidence': trace} if trace else {}),
                        last_skip=skip,last_skip_detail=evidence.get(skip),
                        reservation_rejections=list(evidence.values()),
                        latest=self._public(summary['latest']) if summary else {},
                        last_error=summary.get('last_error', {}),
                        ordinary=export_kind(kinds[False]), follow=export_kind(kinds[True])))

    def recent_errors(self, limit=6):
        if limit <= 0:
            return []
        with self._lock:
            errors = []
            for cid in reversed(self._errors):
                error = self._errors[cid]
                row = self._rows.get(cid)
                errors.append(dict(error, current_status=row.get('status'),
                                   executed_qty=row.get('executed_qty')) if row is not None else dict(error))
                if len(errors) >= limit:
                    break
            return errors

    def _retire_rows(self, rows):
        self._evidence.archive(rows)
        for row in rows:
            error = self._errors.get(row['client_order_id'])
            if error is not None:
                error.update(current_status=row.get('status'), executed_qty=row.get('executed_qty'))

    def prune_before_bar(self, bar_ms, *, keep_cids=(), keep_plans=()):
        """Drop old diagnostic rows after a 3m bar rolls.

        Retire compact exact-plan order evidence BEFORE removing timing rows.
        Active/unknown CIDs stay live; active Signal misses also retain their
        skip evidence until SessionEntryStats can freeze the final detail.
        """
        try:
            cutoff = int(bar_ms)
        except (TypeError, ValueError, OverflowError):
            return 0
        if cutoff <= 0:
            return 0
        keep = {str(cid) for cid in keep_cids if cid}
        keep_plans = set(keep_plans)
        removed = 0
        with self._lock:
            retiring = [row for cid, row in self._rows.items()
                        if cid not in keep and int(row.get('order_bar_open_ms') or 0) < cutoff]
            self._retire_rows(retiring)
            for row in retiring:
                self._rows.pop(row['client_order_id'], None)
                removed += 1
            for key, bucket in list(self._plans.items()):
                kept = deque(cid for cid in bucket if cid in self._rows)
                if kept:
                    self._plans[key] = kept
                else:
                    self._plans.pop(key, None)
            self._recent = deque((cid for cid in self._recent if cid in self._rows), maxlen=512)
            for key in list(self._skips):
                if int(key[1] or 0) < cutoff and key[:3] not in keep_plans:
                    self._skips.pop(key, None)
                    self._skip_evidence.pop(key, None)
                    self._skip_plan_versions.pop(key[:3], None)
            for key in list(self._skip_plan_versions):
                if int(key[1] or 0) < cutoff and key not in keep_plans:
                    self._skip_plan_versions.pop(key, None)
            if removed:
                self.revision += 1
                self._order_revision += 1
                self._summary_cache = None
        return removed
    def skipped(self, symbol, row, session, reason, *, details_factory=None, readonly=False):
        try:
            bar = int(row.get('order_bar_open_ms') or 0)
        except (ValueError, TypeError, OverflowError):
            return
        key = symbol, bar, session, str(row.get('position_id') or '')
        if not all(key[:3]):
            return
        if row.get('strategy_leg'):
            key = (*key, row['strategy_leg'])
        with self._lock:
            if self._skips.get(key) == reason:
                return
            record = None
            if details_factory is not None and reason not in self._skip_evidence.get(key,{}):
                record = dict(details_factory(),checked_at_epoch=time.time(),signal_session_id=session)
                self._skip_evidence.setdefault(key,{})[reason] = record
            self._skips[key] = reason
            self._skips.move_to_end(key)
            self._skip_plan_changed(key)
            if len(self._skips) > 8192:
                evicted,_ = self._skips.popitem(last=False)
                self._skip_evidence.pop(evicted,None)
                self._skip_plan_changed(evicted)
            self.revision += 1
            # Internal ReservationLog only reads frozen evidence. Public
            # consumers still receive their own copy.
            return record if readonly else copy.deepcopy(record)

    def summary(self):
        fields = ('received', 'event_received', 'dequeued', 'decision', 'registered', 'worker',
                  'opportunity_first_owner', 'opportunity_attempt',
                  'journal_submitted', 'write_started', 'prepared', 'written', 'synced', 'persisted', 'durable',
                  'socket_entered', 'socket_ready', 'checked', 'encoded', 'send')
        keys = tuple('_'+name+'_ns' for name in fields)
        with self._lock:
            revision = self._order_revision
            if self._summary_cache is not None and self._summary_cache[0] == revision:
                return self._summary_cache[1]
            # Copy only bounded timestamp fields, then sort outside the lock.
            # Aggregation runs during feedback, never inside quote selection.
            rows = [(*map(r.get, keys), r['client_order_id'])
                    for r in (self._rows[cid] for cid in self._recent)]
        send = fields.index('send')
        def summarize(start, end='send', *, identify_max=False):
            first, last = fields.index(start), fields.index(end)
            queue_end = fields.index('opportunity_first_owner') if (start, end) == ('event_received', 'dequeued') else None
            def last_stamp(row):
                return row[queue_end] if queue_end is not None and row[queue_end] is not None else row[last]
            if identify_max:
                ranked = sorted((row[last]-row[first], row[-1]) for row in rows
                                if row[send] is not None and row[first] is not None and row[last] >= row[first])
                values = [span/1e6 for span, _ in ranked]
                worst_cid = ranked[-1][1] if ranked else None
            else:
                values = sorted((last_stamp(row)-row[first])/1e6 for row in rows
                                if row[send] is not None and row[first] is not None
                                and last_stamp(row) is not None and last_stamp(row) >= row[first])
                worst_cid = None
            metrics = dict(samples=len(values), within_10ms=sum(v <= 10 for v in values),
                p50_ms=round(values[int((len(values)-1)*.5)], 3) if values else None,
                p95_ms=round(values[int((len(values)-1)*.95)], 3) if values else None,
                p99_ms=round(values[int((len(values)-1)*.99)], 3) if values else None,
                max_ms=round(values[-1], 3) if values else None)
            if worst_cid is not None:
                detail = self.order(worst_cid)
                metrics['max_order'] = {key: detail[key] for key in (
                    'symbol', 'client_order_id', 'signal_follow', 'evaluation_source', 'trigger_symbol', 'trigger_source',
                    'quote_source', 'received_epoch_ms', 'send_epoch_ms', 'latencies_ms') if key in detail}
            return metrics
        result = summarize('received', identify_max=True)
        result['trigger'] = summarize('event_received', identify_max=True)
        result['opportunity_service'] = summarize('opportunity_attempt')
        result['stages'] = {name: summarize(start, end) for name, start, end in (
            ('queue_wait', 'event_received', 'dequeued'),
            ('opportunity_retained_wait', 'opportunity_first_owner', 'opportunity_attempt'),
            ('dequeued_to_decision', 'dequeued', 'decision'),
            ('decision_to_registered', 'decision', 'registered'),
            ('registered_to_worker', 'registered', 'worker'),
            ('worker_to_durable', 'worker', 'durable'),
            ('registered_to_persisted', 'registered', 'persisted'),
            ('registered_to_write_started', 'registered', 'write_started'),
            ('registered_to_journal_submitted', 'registered', 'journal_submitted'),
            ('journal_submitted_to_write_started', 'journal_submitted', 'write_started'),
            ('write_started_to_persisted', 'write_started', 'persisted'),
            ('journal_prepare', 'write_started', 'prepared'),
            ('journal_write', 'prepared', 'written'),
            ('journal_sync', 'written', 'synced'),
            ('journal_receipt', 'synced', 'persisted'),
            ('persisted_to_durable', 'persisted', 'durable'),
            ('durable_to_send', 'durable', 'send'),
            ('durable_to_socket', 'durable', 'socket_entered'),
            ('socket_wait', 'socket_entered', 'socket_ready'),
            ('send_guard', 'socket_ready', 'checked'),
            ('sign_encode', 'checked', 'encoded'),
            ('encoded_to_send', 'encoded', 'send'),
            ('worker_to_send', 'worker', 'send'))}
        with self._lock:
            if self._order_revision == revision:
                self._summary_cache = (revision, result)
        return result


class EntrySendProbe:
    """Callable guard plus hooks invoked at the actual checked WS transport."""
    def __init__(self, guard, timings, cid, activity=None):
        self.guard, self.timings, self.cid, self.activity = guard, timings, cid, activity

    def __call__(self):
        return self.guard()

    def stage(self, name):
        if self.timings is not None:
            self.timings.mark(self.cid, name)

    def wire_sent(self):
        stamp_ns, epoch_ms = time.monotonic_ns(), time.time()*1000
        row = {}
        if self.timings is not None:
            self.timings.mark_at(self.cid, 'send', stamp_ns, epoch_ms, transport='WS')
            row = self.timings.order(self.cid)
            received_ns = self.timings.received_monotonic_ns(self.cid)
        else:
            received_ns = None
        latency_ms = ((stamp_ns-received_ns)/1e6
                      if received_ns is not None and stamp_ns >= received_ns else None)
        if self.activity is not None:
            self.activity.entry_wire_send(row.get('symbol', ''), latency_ms, now=epoch_ms/1000)

    def reply_received(self):
        if self.timings is not None:
            self.timings.mark(self.cid, 'response')
