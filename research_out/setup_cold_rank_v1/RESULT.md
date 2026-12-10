# SETUP_COLD_RANK_V1 — RESULT: STOP (first test), 0/1

Seal `c43bdb923175e309` (spec bc9e18c6). Run 2026-12-10.

## Verdict
- On the same day, inside the same price band × ATR-quintile cell, a fire of a COLD setup (trailing-12-month market-excess ≤ 0) is **not better** than a fire of a WARM setup.
- MINE Δ −0.09 → STOP. VERIFY −0.07. Both sit at the centre of the placebo.
- **No Brain change.** Nothing here ranks the candidate pool.

| | MINE 05-12 | VERIFY 13-21 | PROD 22-26 (descriptive) |
|---|---|---|---|
| Δ same day × band × ATR (COLD − WARM) | −0.09 (4/8 yrs, bb −0.37) | −0.07 (5/9, bb −0.27) | +0.04 (bb −0.58; COLD only 10.6 k vs 500 k WARM fires) |
| placebo (1000 shifts): observed percentile | 34 % | 50 % | — |
| pooled, unmatched: COLD vs WARM fires mean M | +0.22 vs +0.10 | +0.17 vs +0.13 | +0.96 vs +0.58 |
| same day only (no cell) | −0.04 | +0.02 | — |
| liquid-500 only | +0.19 | −0.17 (1/9) | — |
| Book60 | −0.11 | −0.25 | — |
| L = 6 / L = 24 | −0.16 / +0.01 | +0.15 / −0.35 (0/9) | — |
| PROD month-level vs total-preserving permutation | | | −0.08 vs perm mean −0.09 (52nd pct) |

## Reading
- **CONTRA_SETUP_V1's "after a bad year" lift is a timing effect.** Pooled, COLD fires look better (+0.22 vs +0.10). On the same day and in the same cell, the difference is gone.
  - Bad trailing years for setups come in the same months for all of them: weak markets.
  - The months that follow are better for every setup, not for the cold ones in particular.
  - That is the known regime tilt (bear / high-vol → oversold pays: REGIME_STYLE_V1), not a setup property.
- **PROD:** cold states are rare because the setups were built on 2021-26. The month-level contrast equals its selection-preserving permutation (no signal beyond the mechanics).
