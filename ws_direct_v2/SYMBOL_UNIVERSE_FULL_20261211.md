# Full USDT perpetual symbol list

`config/symbols.txt` now uses the same **776-symbol** frozen universe as the
November/December and June–October comparisons: **522 PERPETUAL + 254
TRADIFI_PERPETUAL**. It is not the historical 647-symbol list containing settled
contracts, and does not mean 776 simultaneous Trade subscriptions.

Source: local `deliverables/usdt_universe_compare_20261210/manifest.json`,
exchangeInfo snapshot retrieved **2026-12-10 16:47:30 UTC**. The June–October
rerun used the same set. This change reuses that verified version, not a fresh
live exchange query. All 776 were TRADING and quoteAsset=USDT in that snapshot.

- Previous configuration: 514; added 262; removed zero existing symbols.
- Added: 9 ordinary contracts and 253 TradFi contracts (the old list already
  contained one TradFi contract). The 133 previously removed settled symbols
  remain absent. This is not a permanent blacklist for future relistings.
- UTF-8, sorted, unique, one symbol per line; existing comment retained.
- Canonical names SHA256 (no comments, LF after every name):
  `a24c6c984ada4cc7461c579a58884600c2ad5bfdda1af0a2451110f0709b51d3`.
- File SHA256:
  `5de97b31a977f0479a48be38c08c0e4efca77118d062fd6ff662c98f309b3bfa`.
- Source manifest SHA256:
  `bec7159a0ae17aa46573a07b3604f18f6f5a97d346a493085f0fb22f8c67030d`.

## Activation requires synchronized lists

Signal and Trade read this file at startup; **both must restart** to load the
expanded universe. Update the same file on the market machine and restart the
depth5 relay sender, bookTicker sender, and any separate bookTicker IPC process
together with the Trade receiver. Do not mix old/new list versions: sorted
indexes change, causing `relay symbol/group mismatch` with mismatched peers.

At default group sizes, 776 symbols make 8 aggTrade groups (100), 6 direct
bookTicker groups (135), and 16 relay wire groups (50). The bookTicker IPC source
can still use 13 or 135 per group; both are mapped back to the same 50-symbol
wire groups. Its 13-symbol mode has 60 groups. No grouping code or wire format
was changed.

Trade still starts with no unowned subscriptions and waits for ready Signal
eligibility; QV/dvol filters and managed-order/position subscription retention
are unchanged. Full-universe Signal/collector/relay work may increase, so this
configuration expansion is not a CPU, RSS, latency or zero-missed-order guarantee.
No strategy parameters, QV warmup thresholds, production data, accounts, ledgers
or older v1/top-level symbol files were changed; no live process was started.

Validation: source-set/type/status comparison, real Signal/Trade initialization
in temporary state directories, full sender/receiver group-map comparison, and
existing Signal/dynamic-subscription regressions. Run from this directory:

**31 passed in 2.13s** on 2026-12-11. This is configuration validation, not a
776-symbol production throughput or latency test.

```powershell
& 'D:\program\python.exe' -B -m pytest -q tests/test_full_symbol_universe.py tests/test_dual_signal.py tests/test_dynamic_subscriptions.py
```
