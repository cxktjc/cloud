# Dual rotation starts at four groups

Historical build: `20261206-dual-rotation-min-four-groups-v33`; dual v34 adds the 0.20 percentage point similar-price minimum.

## Current behavior

- Below 4 effective ordinary groups, use the regular 1.85% first-admission rule to fill vacancies. Keep existing orders. Do not use the 2.1% rotation ceiling.
- At 4 or more groups, require at least 0.30 percentage points below five groups, 0.22 percentage points from five groups, or 0.20 percentage points when the farthest incumbent is similarly priced to another group. Keep the 2.1% relative-distance ceiling.
- Register and batch-send the replacement pair without waiting for cancellation acknowledgement. Keep old CIDs tracked for cancellation and fill reconciliation.
- Clear legacy rotation permissions created below four groups. Exact cancellations already requested remain tracked. A local rejection cannot restore a below-threshold rotation permission.
- A pending rotation backlog blocks another rotation while a normal vacancy can still be filled.

## Regression coverage

`tests/test_dual_rotation.py` covers the four-group floor, regular vacancy admission, the 0.20 percentage point similar-price threshold and inclusive boundary, the BLESS-style 0.1506 percentage point case, restart/retry behavior, and panel policy text.

No production deployment, Trade restart, or exchange order operation was performed.
