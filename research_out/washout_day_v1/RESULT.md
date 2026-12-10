# WASHOUT_DAY_V1 — RESULT: 0/2 (H1 NULL, H2 STOP)

Seal `64155818fe7bf91a` (spec de05a385). Run 2026-12-10.
- BUSY day = Edge fire stocks ≥ the p90 of the previous 250 days (~11 % of days).
- 493 BUSY days in 2005-21, 64 episodes.

## Verdict
- **H1 — the BUSY-day fire basket vs SPY: NULL.**
  - MINE +0.23. VERIFY **−0.38** (3/9 years, block bound −1.01). PROD −0.07.
- **H2 — BUSY-day fires vs ordinary-day fires, relative to the same day's market: STOP.**
  - MINE +0.14 (< +0.19). VERIFY +0.16 (6/9 years, bound −0.06). PROD +0.03.
- **No Brain change.**

| BUSY days | MINE 05-12 | VERIFY 13-21 | PROD 22-26 |
|---|---|---|---|
| fire basket h20 / SPY h20 | +0.79 / +0.56 | +0.78 / +1.17 | +1.35 / +1.41 |
| basket − SPY (H1) | +0.23 | **−0.38** | −0.07 |
| all-stock equal weight − SPY | −0.01 | −0.61 | −0.65 |
| fires − all-stock equal weight | +0.24 | +0.23 | +0.58 |
| BUSY − non-BUSY at the same SPY drawdown | +0.22 | −0.55 | −0.07 |
| Book exit raw R2: BUSY vs ordinary | +0.66 vs +0.91 | +0.98 vs +1.71 | — |
| account: SPY + washout overlay / SPY / VOLTGT_SPY (Sharpe) | 0.22 / 0.21 / 0.31 | 0.74 / 0.83 / **0.96** | — |

## Reading
- **The BUSY-day return is the market's rebound, and SPY captured it as well or better.** In 2013-21 large caps led the rebounds.
  - Equal-weight stocks −0.61 vs SPY.
  - The fires beat the equal-weight universe (+0.23) but not SPY.
- **The waterfall's busy-day premium does not show in 2004-21.** BRAIN_ACCOUNT_WATERFALL_V1 found +3.52 vs +0.63 on 2021-26 (live, Book exit). Here Book exit raw is lower on BUSY days (+0.98 vs +1.71 in VERIFY).
- **More slots or a basket on mass-fire days would not have helped the account.** The overlay ≈ SPY. VOLTGT_SPY stays the yardstick (Sharpe 0.96 in 2013-21).
