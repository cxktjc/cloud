"""Read-only, process-local accounting of signal entries without exact trade fills.

A new LiveTrade owns a fresh tracker. Never restore this state from a ledger or
feedback file. Entry time is the signal's completed-bar confirmation time, not an
invented intrabar fill time. Positive partial fills count as having opened.
"""
from __future__ import annotations

import heapq
import math
import time
from collections import OrderedDict
from collections.abc import Mapping
from typing import Any

from .. import config as cfg
from .position_identity import is_manual_position
from .entry_timing import EntryTimings
from .entry_diagnostics import unfilled_diagnosis


def positive(value: Any) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    return number if math.isfinite(number) and number > 0 else 0.0


class SessionEntryStats:
    """Observe only validated signal snapshots and executor-owned fill evidence.

    ACKs, aggregate account positions, quotes and model touches are NOT fills.
    A fill with a position_id matches that exact identity; otherwise symbol +
    order bar matches the signal entry bar. Never match by symbol alone.
    """

    MAX_RETAINED_ENTRIES = 8192
    MAX_RETIRED_IDENTITIES = 8192
    MAX_FILL_EVIDENCE = 16384
    MAX_RECENT_UNFILLED_DETAILS = 200

    def __init__(self, *, started_at: float | None = None):
        self.started_at = time.time() if started_at is None else float(started_at)
        self._entries: OrderedDict[tuple[str, str], dict[str, Any]] = OrderedDict()
        self._active_keys: set[tuple[str, str]] = set()
        self._inactive_keys: OrderedDict[tuple[str, str], None] = OrderedDict()
        self._prune_heap: list[tuple[int, int, tuple[str, str]]] = []
        self._prune_index: dict[tuple[str, str], tuple[int, int]] = {}
        self._prune_sequence = 0
        self._retired: OrderedDict[tuple[str, str], dict[str, Any] | None] = OrderedDict()
        self._entry_match_index: dict[tuple[Any, ...], set[tuple[str, str]]] = {}
        self._retired_match_index: dict[tuple[Any, ...], set[tuple[str, str]]] = {}
        self._filled_ids: OrderedDict[tuple[str, str], None] = OrderedDict()
        self._filled_bars: OrderedDict[tuple[str, int], None] = OrderedDict()
        self._filled_bar_position_ids: OrderedDict[tuple[str, int], str | None] = OrderedDict()
        self._unfilled_recent: OrderedDict[tuple[str, str], None] = OrderedDict()
        self._archived_unfilled: OrderedDict[tuple[str, str], dict[str, Any]] = OrderedDict()
        self._completion_candidates: set[tuple[str, str]] = set()
        self._signal_entries = 0
        self._trade_filled_entries = 0
        self._unfilled_entries = 0
        self._cache: dict[str, Any] | None = None
        self._cache_limit = -1
        self.timings = EntryTimings()
        self._cache_timing_revision = -1
        self._current_trade_positions: dict[str, dict[str, Any]] = {}
        self.leg_aware = False
        self._last_signal_observation = None
        self._next_signal_observation_ms = float('inf')
        self._last_prune_before_bar = 0

    def _scope(self, symbol, row):
        return (symbol, row['strategy_leg']) if self.leg_aware and row.get('strategy_leg') else symbol

    def observe_fill(self, symbol: str, row: Mapping[str, Any], *, quantity: Any) -> None:
        """Caller supplies a booked, positive, exact-owned ENTRY fill only."""
        symbol = str(symbol).upper().strip()
        if is_manual_position(row) or not symbol or not positive(quantity):
            return
        identity = (row.get('entry_client_order_id') or row.get('client_order_id')
                    or row.get('entry_order_id') or row.get('order_id'))
        if not identity or str(identity) == '0':
            return
        position_id = str(row.get('position_id') or '')
        bar = int(positive(row.get('order_bar_open_ms') or row.get('entry_bar_open_ms')))
        scope = self._scope(symbol, row)
        if not position_id and not bar:
            return
        if position_id:
            self._remember_fill(self._filled_ids, (scope, position_id))
            self._fill_index(('id', scope, position_id))
        if bar:
            # Keep the stable model event as a fallback when Signal restarts
            # and republishes the same symbol/bar with a new session ID.
            bar_key = (scope, bar)
            self._remember_fill(self._filled_bars, bar_key)
            if bar_key not in self._filled_bar_position_ids:
                self._filled_bar_position_ids[bar_key] = position_id or None
            elif position_id and self._filled_bar_position_ids[bar_key] not in (None, position_id):
                self._filled_bar_position_ids[bar_key] = ''
            self._filled_bar_position_ids.move_to_end(bar_key)
            while len(self._filled_bar_position_ids) > self.MAX_FILL_EVIDENCE:
                self._filled_bar_position_ids.popitem(last=False)
            self._fill_index(('bar', scope, bar))

    def _remember_fill(self, evidence, key):
        evidence[key] = None
        evidence.move_to_end(key)
        while len(evidence) > self.MAX_FILL_EVIDENCE:
            evidence.popitem(last=False)

    def observe_owned_state(self, positions: Mapping[str, Any],
                            tracked_orders: Mapping[str, Any]) -> None:
        """Seed/recheck booked evidence without treating a submitted order as filled."""
        current = {}
        for symbol, row in positions.items():
            if isinstance(row, Mapping):
                symbol = str(row.get('symbol') or symbol) if self.leg_aware else symbol
                self.observe_fill(symbol, row, quantity=row.get('quantity'))
                if positive(row.get('quantity')):
                    current[self._scope(str(symbol).upper(), row)] = dict(
                        position_id=str(row.get('position_id') or ''),
                        entry_bar_open_ms=int(positive(row.get('order_bar_open_ms') or row.get('entry_bar_open_ms'))),
                        client_order_id=str(row.get('entry_client_order_id') or ''),
                        entry_fill_time_ms=int(positive(row.get('entry_fill_time_ms'))),
                        entry_timing=dict(row['entry_timing']) if isinstance(row.get('entry_timing'), Mapping) else {})
        if current != self._current_trade_positions:
            self._current_trade_positions = current
            self._cache = None
        for symbol, row in tracked_orders.items():
            if isinstance(row, Mapping):
                symbol = str(row.get('symbol') or symbol) if self.leg_aware else symbol
                self.observe_fill(symbol, row, quantity=row.get('accounted_entry_qty'))
        self._freeze_unfilled_details(tracked_orders)

    @staticmethod
    def _entry(row: Any, session_id: str) -> tuple[tuple[str, str], dict[str, Any]] | None:
        if not isinstance(row, Mapping) or not positive(row.get('quantity')):
            return None
        symbol = str(row.get('symbol') or '').upper().strip()
        bar = int(positive(row.get('entry_bar_open_ms')))
        available = int(positive(row.get('entry_available_ms'))) or bar + cfg.BAR_MS
        if not symbol or not bar or available != bar + cfg.BAR_MS:
            return None
        position_id = str(row.get('position_id') or '')
        leg = str(row.get('strategy_leg') or '')
        # Session IDs are process/book identities, not trade identities. A
        # Signal restart can republish the same completed-bar entry under a new
        # session ID; symbol + bar + leg is the stable model-entry identity.
        key = (symbol, f'{bar}:{leg}')
        return key, dict(symbol=symbol, position_id=position_id,
                         **({'strategy_leg': leg} if leg else {}),
                         signal_session_id=session_id, entry_bar_open_ms=bar,
                         entry_available_ms=available,
                         exit_due_ms=int(positive(row.get('exit_due_ms'))),
                         exit_available_ms=int(positive(row.get('exit_available_ms'))))

    def _match_keys(self, entry):
        scope = self._scope(entry['symbol'], entry)
        keys = []
        if entry.get('position_id'):
            keys.append(('id', scope, entry['position_id']))
        if entry.get('entry_bar_open_ms'):
            keys.append(('bar', scope, entry['entry_bar_open_ms']))
        return keys

    def _index_add(self, index, identity, entry):
        for key in self._match_keys(entry):
            index.setdefault(key, set()).add(identity)

    @staticmethod
    def _index_remove(index, identity, key):
        identities = index.get(key)
        if identities is not None:
            identities.discard(identity)
            if not identities:
                index.pop(key, None)

    def _unindex(self, index, identity, entry):
        for key in self._match_keys(entry):
            self._index_remove(index, identity, key)

    def _has_fill(self, entry: Mapping[str, Any]) -> bool:
        if entry.get('_trade_filled'):
            return True
        scope = self._scope(entry['symbol'], entry)
        bar_key = (scope, entry['entry_bar_open_ms'])
        fill_pid = self._filled_bar_position_ids.get(bar_key)
        bar_match = (bar_key in self._filled_bars and (self.leg_aware or not entry.get('position_id')
            or fill_pid in (None, entry['position_id'])))
        return ((bool(entry['position_id']) and (scope, entry['position_id']) in self._filled_ids)
                or bar_match)

    def _fill_index(self, key):
        changed = False
        for identity in tuple(self._entry_match_index.get(key, ())):
            entry = self._entries.get(identity)
            if entry is None:
                self._index_remove(self._entry_match_index, identity, key)
                continue
            if key[0] == 'bar' and entry.get('position_id') and not self.leg_aware:
                fill_pid = self._filled_bar_position_ids.get((key[1], key[2]))
                if fill_pid not in (None, entry['position_id']):
                    continue
            if entry is not None and not entry.get('_trade_filled'):
                entry['_trade_filled'] = True
                self._trade_filled_entries += 1
                self._unfilled_entries -= 1
                changed = True
            self._unfilled_recent.pop(identity, None)
            self._archived_unfilled.pop(identity, None)
            self._completion_candidates.discard(identity)
            self._unindex(self._entry_match_index, identity, entry)
        for identity in tuple(self._retired_match_index.get(key, ())):
            entry = self._retired.get(identity)
            if entry is None:
                self._index_remove(self._retired_match_index, identity, key)
                continue
            if key[0] == 'bar' and entry.get('position_id') and not self.leg_aware:
                fill_pid = self._filled_bar_position_ids.get((key[1], key[2]))
                if fill_pid not in (None, entry['position_id']):
                    continue
            self._trade_filled_entries += 1
            self._unfilled_entries -= 1
            self._retired[identity] = None
            self._retired.move_to_end(identity)
            self._archived_unfilled.pop(identity, None)
            self._unfilled_recent.pop(identity, None)
            self._completion_candidates.discard(identity)
            self._unindex(self._retired_match_index, identity, entry)
            changed = True
        if changed:
            self._cache = None

    def _remember_retired(self, identity, entry):
        retained = None
        if not self._has_fill(entry):
            retained = {key: entry[key] for key in (
                'symbol', 'position_id', 'strategy_leg', 'entry_bar_open_ms') if key in entry}
            self._index_add(self._retired_match_index, identity, retained)
        self._retired[identity] = retained
        self._retired.move_to_end(identity)
        while len(self._retired) > self.MAX_RETIRED_IDENTITIES:
            old_identity, old_entry = self._retired.popitem(last=False)
            if old_entry is not None:
                self._unindex(self._retired_match_index, old_identity, old_entry)

    def _remember_unfilled(self, identity):
        self._unfilled_recent[identity] = None
        self._unfilled_recent.move_to_end(identity)
        while len(self._unfilled_recent) > self.MAX_RECENT_UNFILLED_DETAILS:
            old_identity, _ = self._unfilled_recent.popitem(last=False)
            self._archived_unfilled.pop(old_identity, None)
            self._completion_candidates.discard(old_identity)

    def _freeze_unfilled_details(self, tracked_orders):
        if not self._completion_candidates:
            return
        tracked = set()
        for row in tracked_orders.values():
            if not isinstance(row, Mapping):
                continue
            symbol = str(row.get('symbol') or '').upper()
            bar = int(positive(row.get('order_bar_open_ms') or row.get('entry_bar_open_ms')))
            leg = str(row.get('strategy_leg') or '')
            if symbol and bar:
                tracked.add((symbol, bar, leg))
        for identity in tuple(self._completion_candidates):
            entry = self._entries.get(identity)
            if entry is None or entry.get('_trade_filled') or self._has_fill(entry):
                self._completion_candidates.discard(identity)
                continue
            if ((entry['symbol'], entry['entry_bar_open_ms'], entry.get('strategy_leg') or '') in tracked
                    or (entry['symbol'], entry['entry_bar_open_ms'], '') in tracked):
                continue
            self._archived_unfilled[identity] = self._detail(entry)
            self._archived_unfilled.move_to_end(identity)
            self._remember_unfilled(identity)
            self._completion_candidates.discard(identity)

    def _archive_unfilled(self, identity, entry):
        if self._has_fill(entry) or identity in self._archived_unfilled:
            return
        self._archived_unfilled[identity] = self._detail(entry)
        self._archived_unfilled.move_to_end(identity)
        self._remember_unfilled(identity)

    def _mark_inactive(self, identity):
        self._inactive_keys[identity] = None
        self._inactive_keys.move_to_end(identity)
        if identity not in self._prune_index:
            entry = self._entries.get(identity)
            if entry is not None:
                self._prune_sequence += 1
                marker = (int(entry.get('entry_bar_open_ms') or 0), self._prune_sequence)
                self._prune_index[identity] = marker
                heapq.heappush(self._prune_heap, (*marker, identity))
                self._compact_prune_heap()

    def _remove_prune_index(self, identity):
        self._inactive_keys.pop(identity, None)
        self._prune_index.pop(identity, None)
        self._compact_prune_heap()

    def _compact_prune_heap(self):
        if len(self._prune_heap) <= max(64, len(self._prune_index) * 2 + 32):
            return
        self._prune_heap = [(bar, sequence, identity)
                            for identity, (bar, sequence) in self._prune_index.items()]
        heapq.heapify(self._prune_heap)

    def _prune_entries(self):
        overflow = len(self._entries) - self.MAX_RETAINED_ENTRIES
        if overflow <= 0:
            return
        while overflow > 0 and self._inactive_keys:
            identity, _ = self._inactive_keys.popitem(last=False)
            entry = self._entries.get(identity)
            if entry is None or entry.get('signal_active') or identity in self._active_keys:
                continue
            self._archive_unfilled(identity, entry)
            self._remember_retired(identity, entry)
            self._entries.pop(identity, None)
            self._unindex(self._entry_match_index, identity, entry)
            self._remove_prune_index(identity)
            overflow -= 1
        self._compact_prune_heap()

    def observe_signal(self, snapshot: Mapping[str, Any], *, status: str, now: float) -> None:
        """Invalid/stale/unready input never creates entries or ends existing ones.

        Pre-start confirmations (including warmup) are excluded, even when first
        received after start. recent_trades recovers entries that both opened and
        closed between two reads, within the publisher's retained history.
        """
        if status != 'valid' or not snapshot.get('signal_ready'):
            return
        book = snapshot.get('portfolio') or {}
        if not isinstance(book, Mapping):
            return
        session_id = str(snapshot.get('signal_session_id') or book.get('session_id') or '')
        targets = snapshot.get('target_positions')
        if not isinstance(targets, list) or not session_id:
            return
        revision = snapshot.get('signal_revision')
        observation = (session_id, revision) if revision is not None else None
        now_ms = now * 1000
        if (observation is not None and observation == self._last_signal_observation
                and now_ms < self._next_signal_observation_ms):
            return
        recent = book.get('recent_trades') or []
        if not isinstance(recent, list):
            recent = []
        observed: dict[tuple[str, str], dict[str, Any]] = {}
        next_observation_ms = float('inf')
        # Active targets win over an inconsistent duplicate in recent_trades.
        for rows, active in ((recent, False), (targets, True)):
            for row in rows:
                parsed = self._entry(row, session_id)
                if parsed is None:
                    continue
                key, entry = parsed
                if key in self._retired:
                    self._retired.move_to_end(key)
                    continue
                if not self.started_at * 1000 < entry['entry_available_ms']:
                    continue
                eligible_ms = entry['entry_available_ms']
                if not active:
                    if not entry['exit_available_ms']:
                        continue
                    eligible_ms = max(eligible_ms, entry['exit_available_ms'])
                if eligible_ms > now_ms:
                    if eligible_ms < next_observation_ms:
                        next_observation_ms = eligible_ms
                    continue
                entry['signal_active'] = active
                observed[key] = entry
        for key, entry in observed.items():
            old = self._entries.get(key)
            if old is None:
                self._signal_entries += 1
                if self._has_fill(entry):
                    entry['_trade_filled'] = True
                    self._trade_filled_entries += 1
                else:
                    self._unfilled_entries += 1
                    self._remember_unfilled(key)
                self._entries[key] = entry
                if not entry['signal_active']:
                    self._mark_inactive(key)
                    self._completion_candidates.add(key)
                if not entry.get('_trade_filled'):
                    self._index_add(self._entry_match_index, key, entry)
                self._cache = None
            elif {k: v for k, v in old.items() if not k.startswith('_')} != entry:
                was_filled = self._has_fill(old)
                is_filled = was_filled or self._has_fill(entry)
                self._unindex(self._entry_match_index, key, old)
                if is_filled:
                    entry['_trade_filled'] = True
                    if not was_filled:
                        self._trade_filled_entries += 1
                        self._unfilled_entries -= 1
                    self._unfilled_recent.pop(key, None)
                else:
                    self._index_add(self._entry_match_index, key, entry)
                    self._remember_unfilled(key)
                self._entries[key] = entry
                if entry['signal_active']:
                    self._remove_prune_index(key)
                    self._completion_candidates.discard(key)
                else:
                    self._mark_inactive(key)
                    self._completion_candidates.add(key)
                self._cache = None
        # This is a complete valid target snapshot, not a quote or short read gap.
        # Absence can mean close OR a signal data correction; do not invent a fill.
        active_keys = {key for key, entry in observed.items()
                       if entry['signal_active'] and key in self._entries}
        for key in self._active_keys - active_keys:
            if self._entries[key]['signal_active']:
                self._entries[key]['signal_active'] = False
                self._mark_inactive(key)
                self._completion_candidates.add(key)
                self._cache = None
        self._active_keys = active_keys
        self._prune_entries()
        self._last_signal_observation = observation
        self._next_signal_observation_ms = next_observation_ms

    def _has_fill(self, entry: Mapping[str, Any]) -> bool:
        if entry.get('_trade_filled'):
            return True
        symbol = entry['symbol']
        scope = self._scope(symbol, entry)
        bar_key = (scope, entry['entry_bar_open_ms'])
        fill_pid = self._filled_bar_position_ids.get(bar_key)
        bar_match = (bar_key in self._filled_bars and (self.leg_aware or not entry.get('position_id')
            or fill_pid in (None, entry['position_id'])))
        return ((bool(entry['position_id']) and (scope, entry['position_id']) in self._filled_ids)
                or bar_match)

    def _detail(self, entry):
        result = dict({key: value for key, value in entry.items() if not key.startswith('_')},
                      first_order_timing=self.timings.first_for(entry),
                      order_attempts=self.timings.attempts_for(entry))
        result['unfilled_reason'] = unfilled_diagnosis(result['order_attempts'])
        current = self._current_trade_positions.get(self._scope(entry['symbol'], entry))
        if current:
            # Context only: a same-symbol position must never fabricate a
            # fill or supply the first-send timestamp of a different signal.
            result['same_symbol_trade'] = dict(current,
                mismatch_reason=('different_entry_bar' if current['entry_bar_open_ms']
                                 and current['entry_bar_open_ms'] != entry['entry_bar_open_ms']
                                 else 'entry_identity_not_matched'),
                first_order_timing=(self.timings.order(current['client_order_id'])
                                    or current['entry_timing']))
        return result

    def active_evidence_plans(self):
        """Only a few active model legs need old pre-registration skip details.

        Called once on a new bar, not on market messages. Completed misses
        already have their frozen detail and require no live timing history.
        """
        return {(entry['symbol'], entry['entry_bar_open_ms'], entry['signal_session_id'])
                for key in self._active_keys for entry in (self._entries[key],)
                if not self._has_fill(entry)}

    def prune_before_bar(self, bar_ms: int, *, keep_active: bool = True) -> int:
        """Compact old rows while retaining bounded dedupe and miss evidence."""
        try:
            cutoff = int(bar_ms)
        except (TypeError, ValueError, OverflowError):
            return 0
        if cutoff <= 0:
            return 0
        if cutoff == self._last_prune_before_bar:
            return 0
        self._last_prune_before_bar = cutoff
        removed = 0
        def prune(identity, entry):
            nonlocal removed
            self._archive_unfilled(identity, entry)
            self._remember_retired(identity, entry)
            self._entries.pop(identity, None)
            self._unindex(self._entry_match_index, identity, entry)
            self._remove_prune_index(identity)
            removed += 1
        if not keep_active:
            for identity, entry in tuple(self._entries.items()):
                if int(entry.get('entry_bar_open_ms') or 0) < cutoff:
                    prune(identity, entry)
        else:
            while self._prune_heap and self._prune_heap[0][0] < cutoff:
                bar, sequence, identity = heapq.heappop(self._prune_heap)
                if self._prune_index.get(identity) != (bar, sequence):
                    continue
                self._prune_index.pop(identity, None)
                self._inactive_keys.pop(identity, None)
                entry = self._entries.get(identity)
                if entry is not None and not entry.get('signal_active') and identity not in self._active_keys:
                    prune(identity, entry)
        self._compact_prune_heap()
        if removed:
            self._cache = None
        return removed
    def snapshot(self, *, max_rows: int = 12) -> dict[str, Any]:
        """Stable, cached display data; no clocks/ages that force periodic redraws."""
        limit = max(0, int(max_rows))
        timing_revision = self.timings.diagnostic_revision(
            self._cache['recent_unfilled_entries'] if self._cache is not None else ())
        if (self._cache is not None and self._cache_limit == limit
                and self._cache_timing_revision == timing_revision):
            return self._cache
        active = sum(1 for key in self._active_keys
                     if key in self._entries and not self._has_fill(self._entries[key]))
        # Keep the historical newest-by-entry-time ordering even if a late
        # recent_trades row arrives after a newer signal snapshot. The index is
        # itself capped, so sorting it is bounded work.
        candidates = [(self._entries.get(key), self._archived_unfilled.get(key))
                      for key in self._unfilled_recent]
        candidates = [(live, archived) for live, archived in candidates if live is not None or archived is not None]
        candidates.sort(key=lambda pair: (pair[0] or pair[1])['entry_available_ms'], reverse=True)
        selected = candidates[:limit]
        live_details = [live for live, archived in selected if live is not None and archived is None]
        timing_revision = self.timings.diagnostic_revision(live_details)
        details = [(archived if archived is not None else self._detail(live))
                   for live, archived in selected]
        self._cache = {
            'started_at_epoch': self.started_at,
            'scope': 'signal_model_entry_targets_after_trade_start; exact_owned_positive_trade_fill',
            # Signal rows are model targets/positions; they are not exchange
            # fills. Keep the old key for readers, but publish explicit names
            # so the panel cannot imply Signal executed an order.
            'signal_entries': self._signal_entries,
            'signal_model_entries': self._signal_entries,
            'trade_filled_entries': self._trade_filled_entries,
            'unfilled_entries': self._unfilled_entries,
            'signal_targets_without_trade_fill': self._unfilled_entries,
            'active_unfilled_entries': active,
            'ended_unfilled_entries': self._unfilled_entries - active,
            'recent_unfilled_entries': details,
            'recent_entry_errors': self.timings.recent_errors(),
            'details_truncated': self._unfilled_entries > len(details),
            'retained_entry_details': len(self._entries),
            'retained_unfilled_diagnostics': len(self._archived_unfilled),
            'retired_entry_identities': len(self._retired),
            'retained_fill_identities': len(self._filled_ids) + len(self._filled_bars),
        }
        self._cache_limit = limit
        self._cache_timing_revision = timing_revision
        return self._cache
