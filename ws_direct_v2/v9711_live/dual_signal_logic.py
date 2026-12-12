"""Mirror-based signal intents; execution still admits from its own WS quotes."""
import math

from . import config as cfg


def fresh_prices(snapshot, *, now):
    if snapshot is None:
        return {}
    return {s: q for s, q in snapshot.prices.items()
            if math.isfinite(q.price) and q.price > 0
            and now-q.exchange_time_ms/1000 >= -5}


def select_dual_orders(templates, quotes, *, now, incumbents=(), held_positions=()):
    """Keep valid incumbents for their bar; discover NEW/BASE by one anchor.

    Model holdings exclude the same physical symbol, without imposing the
    model's four-position capacity on independent execution discovery.
    """
    held = {r['symbol'] for r in held_positions}
    groups = {}
    for row in templates:
        if (row['symbol'] not in held and math.isfinite(row['limit_price'])
                and row['limit_price'] > 0
                and row['order_bar_open_ms'] <= now*1000 < row['order_bar_open_ms']+cfg.BAR_MS):
            groups.setdefault(row['symbol'], {})[row['strategy_leg']] = row
    desired = []
    stale, near, touched = 0, 0, 0
    incumbents = set(incumbents)
    for symbol, legs in sorted(groups.items()):
        quote = quotes.get(symbol)
        if quote is None:
            stale += 1
            continue
        anchor = legs.get('NEW') or legs['BASE']
        anchor_gap = (quote.price-anchor['limit_price'])/anchor['limit_price']
        discovery_gap = cfg.DUAL_NEW_PLACE_GAP if 'NEW' in legs else cfg.SIGNAL_DISCOVERY_GAP
        within = anchor_gap <= discovery_gap+1e-12
        for row in legs.values():
            gap = (quote.price-row['limit_price'])/row['limit_price']
            near += int(within)
            touched += int(gap < 0)
            kept = row['plan_key'] in incumbents
            if within or kept:
                desired.append(dict(row, observed_price=quote.price,
                    observed_exchange_time_ms=quote.exchange_time_ms, gap=gap,
                    admission_anchor_gap=anchor_gap,
                    reason='incumbent_kept' if kept else 'within_place_gap'))
    return desired, dict(near_place_candidates=near, touched_limit=touched,
                        stale_price_symbols=stale)


def update_intent_counts(totals, *, bar_ms, plans, previous):
    changed = bar_ms != totals.get('bar_ms')
    if changed:
        totals.update(bar_ms=bar_ms, place=0, cancel=0)
        totals['bars'] = totals.get('bars', 0)+1
    placed, removed = len(plans-previous), len(previous-plans)
    totals['place'] += placed
    totals['cancel'] += removed
    totals['total_place'] = totals.get('total_place', 0)+placed
    totals['total_cancel'] = totals.get('total_cancel', 0)+removed
    return dict(totals, keep=len(plans & previous))
