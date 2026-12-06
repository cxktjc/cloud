# Similar-price rotation improvement threshold

Current build: `20261206-dual-rotation-min-four-groups-similar-margin-002-v34`.

Similar-price replacement now requires an inclusive improvement of 0.20 percentage points (`0.002` gap fraction). The general minimum remains 0.30 percentage points below five active ordinary groups and 0.22 percentage points from five groups onward. Thus the similar-price rule is still the least restrictive case, but it no longer allows the prior 0.10 percentage point replacement. The relative-distance ceiling remains 2.1%.

The four-group floor remains: below four effective ordinary groups, preserve existing orders and fill vacancies only under the regular 1.85% first-admission rule. At or above four groups, distance replacement follows the applicable minimum margin, uses paired registration, and retains exact old CIDs for cancellation and fill reconciliation. Existing cancel pacing, minimum order age, and backlog protection are unchanged.

Regression cases cover a similar-price improvement below 0.20 percentage points, the inclusive 0.20 boundary, the BLESS-style 0.1506 percentage point case, vacancy behavior below four groups, restart/retry handling, and terminal policy text.

No production deployment, Trade restart, or exchange order operation was performed.
