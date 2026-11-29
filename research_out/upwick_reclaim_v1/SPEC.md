# UPWICK_RECLAIM_V1 — upper-wick rejection, then a big green bar that reclaims it (sealed 2026-11-29)

User 2026-11-29, DAC screenshot: 07-20 a bar with a long upper wick (rejection, "the next bar should go down"), 07-21 instead a
strong green bar closing above it, then the rally. "es oreuli minda rom signalad vaqciot."

| | definition |
|---|---|
| bar 1 (t−1) | upper wick ≥ 50 % of range, body ≤ 35 % of range, range ≥ 0.8 ATR |
| bar 2 (t) | green, body ≥ 60 % of range and ≥ 0.7 ATR, close > bar 1 high |
| DAC check | 07-20: wick 65 %, body 17 %, 1.28 ATR · 07-21: body 79 %, 1.06 ATR, 131.46 > 130.62 |

Universe liquid-500 (daily top 500 by $ volume), Book21 frame 2004-26, entry next open, Book exit.

| test | measure | first test (MINE) |
|---|---|---|
| H1 | Book R2 − same-day L500 mean | STOP if < +0.19 |
| H2 | Book R2 − same-day mean of the SAME green bar without the wick bar (G2 ∧ ¬W1) | STOP if < +0.10 |

k = 2, α = 0.025. Verdict: verdict_v3 on MINE 2004-12 + VERIFY 2013-21 (≥ +0.19, block bound > 0, VERIFY > 0, ≥ 200 days,
≥ 100 tickers). HOLDOUT 2022-26 descriptive (contains the DAC example). Descriptive: A2, h5/h10/h20, bands, years, eras,
SPY regime, bar-1 colour, bar-2 gap, top-20 tickers removed.

Prior art: pin bar ≈ 0 (VSA); WICK_TRAP_V1 WP↓→WC↑ −0.16 (breakout chase); WC↑ −0.14. Nothing changes in the app or the Brain.
