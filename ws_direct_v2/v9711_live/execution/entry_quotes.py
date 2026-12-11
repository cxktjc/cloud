"""Freeze which valid quote(s) satisfy this exact entry's distance ceiling."""
import math
from ..entry_policy import at_most

SEND_RECHECK_GAP = .015
# Absolute gap allowance at the final dual rotation check only (0.1pp).
# Never feed this back into initial admission or the frozen Signal limit.
SEND_RECHECK_TOLERANCE = .001


def admission_gap(detail, limit):
    """Signed OR gap from frozen, valid same-symbol admission prices."""
    if not math.isfinite(limit) or limit <= 0:
        return None
    prices = [price for key in ('entry_tick', 'entry_bid0')
              if isinstance(price := detail.get(key), (int, float)) and math.isfinite(price) and price > 0]
    return (min(prices)-limit)/limit if prices else None


def qualify_quote(quote, limit, ceiling, *, following=False):
    gaps = {key: (quote[key]-limit)/limit
            if quote.get(key) is not None and limit > 0 else None for key in ('tick', 'bid0')}
    valid = limit > 0 and any(quote.get(key) is not None for key in gaps)
    tick = gaps['tick'] is not None and ceiling is not None and at_most(gaps['tick'], ceiling)
    depth = gaps['bid0'] is not None and ceiling is not None and at_most(gaps['bid0'], ceiling)
    label = ('signal_follow' if valid else 'none') if following else (
        'all' if tick and depth else 'tick' if tick else 'depth' if depth else 'none')
    result = dict(entry_qualified_by=label, entry_quote_source=quote.get('source'),
                entry_tick=quote.get('tick'), entry_bid0=quote.get('bid0'),
                entry_tick_gap=gaps['tick'], entry_depth_gap=gaps['bid0'],
                entry_gap_ceiling=None if following else ceiling)
    if quote.get('bid_origin'):
        result['entry_bid_origin'] = quote['bid_origin']
    if quote.get('touch_evidence') and label != 'none':
        result['entry_touch_evidence'] = dict(quote['touch_evidence'])
    if quote.get('opportunity_evidence') and label != 'none':
        result['entry_opportunity_evidence'] = dict(quote['opportunity_evidence'])
    if quote.get('relay_evidence') and ((depth and not tick) or following and quote.get('tick') is None):
        result['entry_relay_evidence'] = dict(quote['relay_evidence'])
    return result


QUOTE_FIELDS = ('entry_qualified_by', 'entry_quote_source', 'entry_tick', 'entry_bid0',
                'entry_tick_gap', 'entry_depth_gap', 'entry_gap_ceiling', 'entry_quote_policy',
                'entry_recheck_gap', 'entry_recheck_threshold', 'entry_send_check', 'entry_relay_evidence',
                'entry_bid_origin', 'entry_touch_evidence', 'entry_admission_mode', 'entry_opportunity_evidence',
                'entry_recheck_original_ceiling', 'entry_recheck_tolerance')
