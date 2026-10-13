# SEQ3_TURN_V1 — 3-bar token sequences at new lows / highs: reversal vs continuation (2026-10-13)

**Question (user).** After reading AMD 09-03/04, 01-09/12 and OSCR 03-30/31 bar by bar: "can we look at 3-bar sequences that tell us reversal or continuation?" Spec sealed `40364cd2bc973368`, VERIFY read once.

**Design.** Token per bar = direction {T, Z} × RSI2 state {R2L, R2X, R2H, R2D, −} × gap {G (G2/G3), −}; sequence = the last three tokens of the same ticker. Universe-wide, close ≥ $21, 2021-10..2026-10, bars needing 20 forward bars. Two blocks: **BOTTOM** = a new 10-day low inside the three bars (nl3), **TOP** = a new 10-day high (nh3). Label from close[t]: first touch within 20 bars of +2·ATR (UP) vs −2·ATR (DOWN), same bar → DOWN; y = UP. lift = Σy / Σ stratum P(UP), strata pos20 quintile × nl3 × nh3 × ATR% tercile × year; day-clustered bootstrap, α = 0.05/424/2. Cells = sequences with ≥300 MINE fires: **k = 424** (211 BOTTOM, 213 TOP). PASS also needs ≥4/5 years, ≥200 VERIFY fires, flood ≤ 20 %; every PASS was to be re-tested against the base of its LAST token alone (does the sequence add to the last bar?). Rows: 1,563,790 (MINE 699k / VERIFY 864k), P(UP) 0.42 / 0.46.

**Prediction (sealed):** Z.R2L|Z.R2L|T.R2X at BOTTOM ×1.2–1.3; Z.R2L×3 continuation; most PASS cells would fail the last-bar control.

## Result: 0 / 424 PASS (the last-bar control was never reached)
| block | lift VERIFY q05 / q25 / median / q75 / q95 | corr(MINE lift, VERIFY lift) |
|---|---|---|
| BOTTOM (211) | 0.90 / 0.96 / **1.00** / 1.05 / 1.14 | 0.38 |
| TOP (213) | 0.92 / 0.97 / **1.00** / 1.03 / 1.10 | 0.15 |

The predicted cells, with tens of thousands of fires, are precise nulls: **Z.R2L|Z.R2L|T.R2X** (the AMD/V/OSCR pattern — two bear bars with RSI2 low, then a bull bar that reclaims) lift **0.974 [0.89, 1.05]**, n = 20,335; Z.R2L×3 (pure continuation) 0.968 [0.88, 1.05], n = 26,322; …|T.R2X|T.R2H 0.977; with a gap on the reclaim bar 0.946. The best BOTTOM cells (Z.R2L.G|T.R2L.G|Z.R2L.- ×1.41 [0.79, 1.89], n = 1,223) are small cells with ±0.5 CIs and MINE lifts near 1 — noise; the same for TOP (best ×1.15, CI crosses 1). No cell excludes 1 even before the year and flood rules.

**xbook column skipped:** `conf_oos/scored.parquet` is joined by row index against the DB, and the nightly update of 2026-10-13 added rows, so the index no longer aligns (0.2 % match). Any future use of that join must rebuild the index map; the three studies of 2026-10-12 ran before the update and are unaffected.

## Verdict
- **A 3-bar token sequence does not tell reversal from continuation.** The pattern that looked like the signature of every bottom we read this week (bear·R2L → bear·R2L → bull·R2X) occurs 20k times out of sample and resolves up 44 % of the time — exactly its location base rate.
- This agrees with every sequence study in the book (robust-seq 2371→969, EDGE∩seq, geometric seqs, TZL label leak): the order of bars carries nothing once location is fixed. What made AMD 01-12 / 09-03 and V 10-02 readable was the **edge layers on those bars** (🧊CF, ZRT, 🕐DR, HB15, CONF top band, 1H/4H REV), not the T/Z/R2 grammar around them.
- Nothing built.
