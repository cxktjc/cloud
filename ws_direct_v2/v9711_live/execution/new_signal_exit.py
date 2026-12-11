"""Exit owned NEW legs absent from an authoritative completed-bar Signal.

Normalize only immutable Signal publications; the existing bounded position exit
loop does exact identity membership checks, not a second all-market scan.
"""
from __future__ import annotations

import logging
import math

from .. import config as cfg

LOG = logging.getLogger('v9711.dual.trade')
NEW_SIGNAL_ABSENT = 'new_signal_absent'


def _bar(value):
    if type(value) is not int or value <= 0 or value % cfg.BAR_MS:
        raise ValueError('invalid Signal bar')
    return value


def _identities(rows, through):
    identities = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError('invalid Signal position')
        symbol, leg = row.get('symbol'), row.get('strategy_leg')
        bar = _bar(row.get('entry_bar_open_ms'))
        quantity = float(row.get('quantity') or 0)
        if (not isinstance(symbol, str) or not symbol.strip() or leg not in ('NEW', 'BASE')
                or bar > through or not math.isfinite(quantity) or quantity <= 0):
            raise ValueError('invalid Signal position identity/quantity')
        identity = symbol, leg, bar
        if identity in identities:
            raise ValueError('duplicate Signal position identity')
        identities.add(identity)
    return frozenset(identities)


def completed_signal(payload, status):
    """Missing/inconsistent data is never evidence of an empty model book."""
    if status != 'valid' or payload.get('signal_ready') is not True:
        return None
    try:
        portfolio, targets = payload['portfolio'], payload['target_positions']
        if (not isinstance(portfolio, dict) or not isinstance(targets, list)
                or not isinstance(portfolio.get('positions'), dict)):
            return None
        session, revision = payload['signal_session_id'], payload['signal_revision']
        if (not isinstance(session, str) or not session
                or portfolio.get('session_id') != session or type(revision) is not int or revision < 0
                or portfolio.get('revision') != revision):
            return None
        bar = _bar(payload['bar_open_ms'])
        through = _bar(portfolio['last_processed_bar_open_ms'])
        if through != bar-cfg.BAR_MS:
            return None
        held = _identities(targets, through)
        if held != _identities(portfolio['positions'].values(), through):
            return None
        generated, expires = float(payload['generated_at_epoch']), float(payload['expires_at_epoch'])
        if not all(math.isfinite(v) and v > 0 for v in (generated, expires)) or expires < generated:
            return None
        return dict(held=held, bar=bar, through=through, session=session, revision=revision,
                    generated=generated, expires=expires)
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


class NewSignalExitMixin:
    def _refresh_new_signal_exit(self, payload, status):
        previous = getattr(self, '_new_signal_exit_publication', None)
        if previous is not None and previous[0] is payload and previous[1] == status:
            return
        self._new_signal_exit_snapshot = completed_signal(payload, status)
        self._new_signal_exit_publication = payload, status

    def _new_signal_exit_reason(self, key, pos, now):
        snapshot = getattr(self, '_new_signal_exit_snapshot', None)
        if pos.get('strategy_leg') != 'NEW' or pos.get('exit_reason') or snapshot is None:
            return None
        if (not snapshot['bar'] <= now*1000 < snapshot['bar']+cfg.BAR_MS
                or not 0 <= now-snapshot['generated'] <= cfg.DESIRED_TTL_SECONDS
                or now > snapshot['expires']):
            return None
        entry_bar = int(pos['entry_bar_open_ms'])
        if (entry_bar > snapshot['through']
                or (pos['symbol'], 'NEW', entry_bar) in snapshot['held']):
            return None
        # Persist once even if cancelling the partial remainder fails or an
        # unknown close must be queried after restart. No quote is needed.
        evidence = dict(symbol=pos['symbol'], strategy_leg='NEW', entry_bar_open_ms=entry_bar,
            signal_bar_open_ms=snapshot['bar'], signal_processed_bar_open_ms=snapshot['through'],
            signal_session_id=snapshot['session'], signal_revision=snapshot['revision'],
            detected_at_epoch=now)
        pos.update(exit_reason=NEW_SIGNAL_ABSENT, new_signal_exit_evidence=evidence)
        self.ledger.save()
        LOG.info('dual NEW Signal absence exit symbol=%s entry_bar=%s cid=%s '
                 'signal_bar=%s processed_bar=%s session=%s revision=%s quantity=%s',
                 pos['symbol'], entry_bar, key, snapshot['bar'], snapshot['through'],
                 snapshot['session'], snapshot['revision'], pos['quantity'])
        return NEW_SIGNAL_ABSENT
