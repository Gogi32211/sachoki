# TURN_GAP_V1 — does the 🔄 vs 🔄+ gap / crossing mean anything? · 2026-10-11 · spec `c16140841baf779d`

**Design.**
- Both models were fitted on MINE only (2021-08..2023-12).
- x = TURN%+ ÷ TURN%.
- cross = TURN%+ moves above TURN% today (it was ≤ yesterday).
- LOW = a new 10-day low only; HIGH = a new 10-day high only.
- Every contrast is stratified by the TURN%+ decile, so the gap cannot borrow the level.
- Outcomes:
  - (a) turn — the calibration residual piv3 − p+;
  - (b) return — xbook, the book60 path-sim minus the same day × ATR-bucket mean.
- Testing: k = 8, Bonferroni (99.375 % day-clustered CI); VERIFY 2024..2026-09 read once.

| H | outcome | VERIFY | CI | 2022 / 23 / 24 / 25 / 26 | $21-89 | verdict |
|---|---|---:|---|---|---:|---|
| H1 LOW top-x vs bottom-x | turn | −17.9 | −37.3..7.4 | −37 / 12 / 37 / −29 / −18 | −11.8 | FAIL |
| H1 | xbook | +1.12 | −3.09..5.72 | −1.3 / −5.0 / 4.8 / 0.2 / 1.3 | +5.1 | FAIL |
| H2 HIGH top-x vs bottom-x | turn | −8.4 | −34.6..28.6 | 0.9 / −30 / 7.9 / −11.7 / −4.8 | −31.2 | FAIL |
| H2 | xbook | +6.77 | −1.12..12.79 | −26.5 / 8.4 / −0.2 / 8.3 / 2.4 | +11.6 | FAIL |
| **H3 LOW cross vs none** | **turn** | **+2.14** | 0.25..4.13 | 2.2 / −0.2 / 1.7 / 2.1 / 2.6 | +2.4 | **PASS** |
| H3 | xbook | −0.21 | −0.71..0.24 | −0.1 / 0.2 / 0.0 / −0.4 / −0.2 | −0.2 | FAIL |
| H4 HIGH cross vs none | turn | +1.06 | −0.01..2.17 | 2.8 / 1.0 / 1.1 / 0.9 / 1.1 | +1.4 | FAIL (CI touches 0) |
| H4 | xbook | +0.01 | −0.38..0.42 | −0.4 / −0.1 / −0.1 / −0.1 / 0.3 | +0.3 | FAIL |

Units: percentage points.

**Reading.**
- **No return information.** All four xbook contrasts are NULL. The gap and the crossing do not say "buy" or "sell".
- **Crossing on a new-low bar (H3).** The bar turns about 2 pp more often than TURN%+ itself predicts (4/5 years). That is a small calibration residual, i.e. turn information only. HIGH is the same size but not significant.
- **Estimator caveat (H1/H2).** The tercile contrasts are unstable: the pre-registered weight (A-group count) lets sparse top-decile strata with few bottom-x rows dominate. The CIs are very wide, so H1/H2 are "cannot tell", not evidence either way.

**Built:** nothing.
