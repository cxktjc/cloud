# WS speed and close-receipt integrity validation (2026-12-03)

## Findings

The supplied 07:20-07:21 UTC excerpt is not evidence that a market socket disconnected. It records order-query `API:-2013`, a query `ConnectionError`, and receiver-loop lag up to 603.961 ms with market queue depth 0. At 07:21 the trade owner then raised `dual close cumulative quantity conflict` from an exact close callback, retried the same callback in maintenance and quote handling, and exited at 07:21:05.447. That application failure can leave trade WS service stopped and must be separated from public market-stream EOF.

Historical server-side probes are documented in `VALIDATION_WS_DISCONNECT_DIAGNOSTICS.md`: multiple public connections received valid data then ended with EOF or remote TLS close within roughly 4-12 seconds, including independent clients. This is not a healthy steady state. Automatic group reconnect exists; neither the probe nor current excerpt proves a specific Binance node, cloud network, or local cause. This change does not modify heartbeat or reconnect policy.

## Changes

- `DualMarket.entry_prices()` keeps both feed locks to one pass each for up to 16 symbols. A dual owner price snapshot can include four position legs plus eight pending groups (up to 12 distinct symbols); those previously fell back to a per-symbol full `price_maps()` pass. Larger/unbounded requests still use the existing full snapshot implementation. Freshness, source validity, generations and rejection watermarks are unchanged.
- A close receipt with non-finite, negative, or over-request cumulative quantity now remains attached to its exact close CID/position as `FILL_QUANTITY_PENDING`. It is neither clamped nor accounted, and new entries pause. Repeated identical invalid receipts do not repeatedly save/log. A later exact in-range receipt can recover normally. If evidence remains invalid, the position and CID remain retained for reconciliation; there is no automatic replacement close.
- Build marker is `20261203-dual-speed-integrity-v18`.

## Verification

- 137 targeted dual trade, close evidence, price view, book ticker, queue pressure and WS recovery unit tests passed.
- Python compile and `git diff --check` passed.
- 12-symbol local price-view microbenchmark, 5,000 iterations: full `price_maps()` P95 28.0 us; batched `entry_prices()` P95 21.3 us (23.9% lower). This isolates a small owner valuation path; it is not end-to-end latency or cloud production evidence.
- Full suite: 944 tests, four failures. Three reproduce independently in unrelated pre-existing areas: reservation evidence log-count assertion, two ingress v12 invalidation assertions, and ticker-readiness test fixture incompatibility (`SnapshotState.update()` rejects `event_time_ms`). Targeted tests for the touched modules pass.
- No live websocket, exchange, cloud runtime or order submission was used. The code has not been deployed or restarted in production.
