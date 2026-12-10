# Removed trading symbols - 2026-12-10

Removed these 133 symbols directly from `config/symbols.txt` (647 -> 514).
This is an audit record only, NOT a runtime skip list. No new filtering logic.
Signal and Trade already read the same `config/symbols.txt` at startup.

Source: https://fapi.binance.com/fapi/v1/exchangeInfo
Retrieved: 2026-12-10 16:34:57 UTC. All 133 returned SETTLING with past deliveryDate.
All 514 remaining configured symbols returned TRADING in that response.
Historical market data and Signal/Trade ledgers are not deleted or rewritten.

## Apply together on both machines

Signal and Trade load the file at startup: both must restart after updating it.
The depth/bookTicker relay uses sorted symbol indexes for its wire groups.
Update the same symbols file on the market machine and restart ALL relay producers
(depth5 sender, bookTicker sender, and any separate bookTicker IPC publisher)
along with the Trade receiver. Keeping an old 647-symbol sender against the new
514-symbol receiver causes relay symbol/group mismatches or invalid groups.
Do not mix symbol-list versions across relay peers. No deployment is performed here.

## Verification

- Exact set comparison against the prior 647-symbol file: 133 removals, zero additions;
  the remaining 514 symbols retain their original sorted order and UTF-8 names.
- Actual DualSignal and DualTrade initialization in temporary state directories:
  both load 514 symbols; no network, live state writes, or startup subscriptions.
- `D:\program\python.exe -B -m pytest -q tests/test_dual_signal.py tests/test_dynamic_subscriptions.py`:
  28 passed. This is configuration/regression validation, not a production stress test.

## Removed symbols (133)

```text
1000000BOBUSDT
1000WHYUSDT
1000XUSDT
42USDT
A2ZUSDT
ACXUSDT
AGIXUSDT
AI16ZUSDT
AIUSDT
ALPACAUSDT
ALPHAUSDT
AMBUSDT
ATAUSDT
B3USDT
BADGERUSDT
BAKEUSDT
BALUSDT
BIDUSDT
BLZUSDT
BNXUSDT
BOBUSDT
BONDUSDT
BSWUSDT
CHESSUSDT
COMBOUSDT
COMMONUSDT
COSUSDT
CUDISUSDT
DAMUSDT
DARUSDT
DEFIUSDT
DEGENUSDT
DEGOUSDT
DENTUSDT
DFUSDT
DGBUSDT
DMCUSDT
DUSDT
EPICUSDT
EPTUSDT
FIOUSDT
FISUSDT
FLMUSDT
FORTHUSDT
FTMUSDT
FTTUSDT
FUNUSDT
FXSUSDT
GHSTUSDT
GLMRUSDT
HFTUSDT
HIFIUSDT
HIGHUSDT
HIPPOUSDT
HOOKUSDT
ICXUSDT
IDEXUSDT
IPUSDT
IRUSDT
KDAUSDT
KEYUSDT
KLAYUSDT
LEVERUSDT
LINAUSDT
LOKAUSDT
LOOMUSDT
LRCUSDT
MBOXUSDT
MEMEFIUSDT
MILKUSDT
MITOUSDT
MKRUSDT
MLNUSDT
MYROUSDT
NEIROETHUSDT
NFPUSDT
NKNUSDT
NTRNUSDT
NULSUSDT
OBOLUSDT
OCEANUSDT
OLUSDT
OMGUSDT
OMNIUSDT
OMUSDT
ORBSUSDT
OXTUSDT
PERPUSDT
PHBUSDT
PONKEUSDT
PORT3USDT
PROMPTUSDT
PTBUSDT
PUFFERUSDT
PUMPBTCUSDT
QUICKUSDT
RADUSDT
RAYUSDT
RDNTUSDT
REEFUSDT
REIUSDT
RENUSDT
RLSUSDT
RVVUSDT
SCRTUSDT
SCUSDT
SKATEUSDT
SLERFUSDT
SNTUSDT
STGUSDT
STORJUSDT
STPTUSDT
STRAXUSDT
SWELLUSDT
SYSUSDT
TANSSIUSDT
TOKENUSDT
TRUUSDT
UNFIUSDT
UXLINKUSDT
VANRYUSDT
VELODROMEUSDT
VFYUSDT
VICUSDT
VIDTUSDT
VINEUSDT
VOXELUSDT
WAVESUSDT
XCNUSDT
XEMUSDT
YALAUSDT
ZKJUSDT
ZRCUSDT
```
