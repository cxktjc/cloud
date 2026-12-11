"""Bounded, compact order evidence retained after detailed timing eviction.

Written only when timing rows are retired, never for every market message.
No account authority, order retries, files, or unbounded per-CID history.
"""
from collections import OrderedDict


ERROR_FIELDS = ('symbol', 'strategy_leg', 'client_order_id', 'signal_follow',
                'submit_error_category', 'submit_error_reason', 'submit_error_code',
                'submit_error', 'submit_error_epoch_ms')
ATTEMPT_FIELDS = ('client_order_id', 'send_epoch_ms', 'cancel_requested_epoch_ms',
                  'cancel_send_epoch_ms', 'terminal_epoch_ms', 'status', 'cancel_reason',
                  'cancel_override_reason', 'order_limit_price')


def summarize(rows, *, compact=False):
    """Aggregate once; at most first/latest public detail and six attempts."""
    if not rows:
        return {}
    # The live plan deque and retirement groups preserve registration order.
    latest = rows[-1]
    sent = [r for r in rows if '_send_ns' in r]
    first = min(sent, key=lambda r: r['_send_ns']) if sent else rows[0]
    error = max((r for r in rows if r.get('submit_error_category')),
                key=lambda r: r.get('submit_error_epoch_ms', 0), default={})
    def detail(row):
        # Freeze the row mapping; nested quote/clock snapshots are immutable.
        # Public conversion/deep-copy happens only for the few requested model
        # entries, not for thousands of old plans at a bar boundary.
        return {k: v for k, v in row.items() if not compact or k != 'quote_history'}
    latest_detail = detail(latest)
    return dict(registered=len(rows), sent=len(sent), latest=latest_detail,
        last_error={k: error[k] for k in ERROR_FIELDS if k in error},
        first_registration_ms=rows[0].get('registered_epoch_ms'),
        first_send_ms=first.get('send_epoch_ms') if sent else None,
        _registration_seq=rows[0]['_evidence_sequence'],
        _latest_seq=latest['_evidence_sequence'], _first=latest_detail if first is latest else detail(first),
        _first_key=(0, first['_send_ns']) if sent else (1, first['_evidence_sequence']),
        _recent=[(r['_evidence_sequence'], {k: r[k] for k in ATTEMPT_FIELDS if k in r})
                 for r in rows[-6:]])


def merge(a, b):
    if not a:
        return b
    if not b:
        return a
    latest = max((a, b), key=lambda r: r['_latest_seq'])
    first = min((a, b), key=lambda r: r['_first_key'])
    registered = min((a, b), key=lambda r: r['_registration_seq'])
    error = max((a['last_error'], b['last_error']),
                key=lambda r: r.get('submit_error_epoch_ms', 0))
    return dict(registered=a['registered']+b['registered'], sent=a['sent']+b['sent'],
        latest=latest['latest'], last_error=error,
        first_registration_ms=registered['first_registration_ms'], first_send_ms=first['first_send_ms'],
        _registration_seq=registered['_registration_seq'],
        _latest_seq=latest['_latest_seq'], _first=first['_first'], _first_key=first['_first_key'],
        _recent=sorted(a['_recent']+b['_recent'], key=lambda r: r[0])[-6:])


def export_kind(summary):
    latest = summary.get('latest') or {}
    return dict(registered=summary.get('registered', 0), sent=summary.get('sent', 0),
        first_registration_ms=summary.get('first_registration_ms'), first_send_ms=summary.get('first_send_ms'),
        latest_status=latest.get('status'), latest_id=latest.get('client_order_id'),
        latest_end_reason=latest.get('cancel_override_reason') or latest.get('cancel_reason') or latest.get('retired_reason'),
        latest_executed_qty=latest.get('executed_qty'),
        recent_attempts=[r for _, r in summary.get('_recent', ())], last_error=summary.get('last_error', {}))


class EntryEvidence:
    MAX_PLANS = 1024

    def __init__(self):
        self.plans = OrderedDict()
        self.index = {}

    @staticmethod
    def key(row):
        return (row['symbol'], row['order_bar_open_ms'], row['signal_session_id'],
                row.get('strategy_leg', ''), row.get('position_id', ''))

    def archive(self, rows):
        groups = {}
        for row in rows:
            groups.setdefault(self.key(row), []).append(row)
        for key, group in groups.items():
            saved = self.plans.setdefault(key, {})
            for following in (False, True):
                selected = [r for r in group if r['signal_follow'] == following]
                if selected:
                    saved[following] = merge(saved.get(following, {}), summarize(selected, compact=True))
            self.plans.move_to_end(key)
            self.index.setdefault(key[:3], set()).add(key)
            while len(self.plans) > self.MAX_PLANS:
                old, _ = self.plans.popitem(last=False)
                bucket = self.index[old[:3]]
                bucket.remove(old)
                if not bucket:
                    del self.index[old[:3]]

    def matching(self, entry):
        key = entry['symbol'], entry['entry_bar_open_ms'], entry['signal_session_id']
        for saved_key in self.index.get(key, ()):
            if (entry.get('strategy_leg') and saved_key[3] != entry['strategy_leg']
                    or saved_key[4] and entry.get('position_id') and saved_key[4] != entry['position_id']):
                continue
            yield self.plans[saved_key]

    def combined(self, entry, rows):
        kinds = {False: {}, True: {}}
        for saved in self.matching(entry):
            for following, summary in saved.items():
                kinds[following] = merge(kinds[following], summary)
        for following in kinds:
            selected = [r for r in rows if r['signal_follow'] == following]
            kinds[following] = merge(kinds[following], summarize(selected))
        return kinds, merge(kinds[False], kinds[True])
