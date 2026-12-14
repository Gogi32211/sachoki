# CODE_LEVEL_CLUSTER_BASE_V1 — spec (sealed 2026-12-14; plan approved by the user "ki")

The user asked to add "the cluster must be in a base / zone" to CODE_LEVEL_CLUSTER_V1 (0/3 anywhere). Same rows, outcome (first ±2 ATR close from close[t]
within 20 bars), cells, helpers and verdict code; restricted to BASE rows.

**BASE** = 25-bar range ≤ 20 % of price and no new 60-bar low in the last 10 bars. First tried 0.35 (the earlier "base" census: 76 % of rows, filters
nothing — outcome-free) → the tight 0.20 variant, fixed here; it still covers 62.58 % of rows, so a large change is not expected.
The zones_v2 variant is not tested.

Census: CORE events in BASE 1,951 / 2,107 / 874 (2004-12 / 2013-21 / 2022-26; 64.6 % of all CORE events;
rising 1,631, falling 2,490; 1,052 tickers, 2,673 days). Ordinary BASE rows 1,341,765.
Contract: rows are CODE_LEVEL_CLUSTER_V1's (PASS); the BASE flag is checked against a brute-force loop (0 mismatches).

Tests (k = 2, α = 0.025): first test per hypothesis MINE difference < +0.05 → STOP. SUPPORTED: pooled ≥ +0.05, block bound > 0, MINE > 0, VERIFY > 0, ≥ 200 days, ≥ 100 tickers. WEAK: ≥ +0.025 and day bound > 0.
No new independent review (only the flag and the masks are new; see spec.json).
