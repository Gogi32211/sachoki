# CODE_LEVEL_CLUSTER_V1 — spec (sealed 2026-12-14; plan approved by the user "ki")

**The user's picture.** T9 / T5 bars show up several times at about one price inside a few bars (NFLX 2024-11, 2025-04, 2025-06; AMD 2026-02);
that fixes a line after which price goes up or down; a later T9 a little higher than the previous = rising trend; the inside-bar codes
Z10 T10 T12 Z5 Z9 Z11 sometimes alternate at the same price.

## Data contract
- Book21 stitched frame, EVAL rows 2,788,545 (liquid-500, >= 60 bars, no step > 35 % in t-19..t); lake match 100 %. `check_frame.py --features`: **PASS**, no warning.
- Knowability: every flag at t uses bars t-9..t only; the outcome is computed in test.py from t+1.
- Census (outcome-free): CORE events 2004-12 3,032 · 2013-21 3,150 · 2022-26 1,448 (3,392 days, 1,389 tickers; rising 2,479, falling 3,872, flat 1,279); ALL-only events 73,474 (2,385 tickers); ordinary rows 2,200,953.
- Era: T9 / T5 codes are candle geometry, no fitted rule; 2022-26 reported, not decisive.

## Pre-seal review (independent agent) — one severe defect, fixed
Barriers around the cluster mean would hand a cluster row an offset d = (close[t] - m)/ATR (|d| < 1 ATR): for a driftless walk P(up) ≈ (2+d)/4 —
and 'rising' forces d > 0, so H2 would have passed on arithmetic alone. Now **every row uses barriers around close[t]**; the cluster price is
a definition only. Also: the cell has a 10-bar range/ATR bucket (a cluster is a tight-range row), the resolved share is reported by arm,
and the cluster is compared with ordinary code bars (descriptive).

## Tests (k = 3, α = 0.0167)
First test per hypothesis: MINE difference < +0.05 → STOP. SUPPORTED: pooled difference ≥ +0.05, block bound > 0, MINE > 0, VERIFY > 0, ≥ 200 days, ≥ 100 tickers.
WEAK: ≥ +0.025 and day bound > 0. Money (M) is descriptive only.
