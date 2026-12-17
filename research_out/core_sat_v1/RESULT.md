# CORE_SAT_V1 — 0/2 STOP

Seal 36d547307858a41c (commit 26a5f322).
- Arm: SPY core + Coil-Floor / 🏆RS / 🕐DR satellite.
- Universe: as-traded.
- 467,460 trades.

**H1 — trade vs SPY over the same days (pp, after 15 bp/side)**

| | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 |
|---|---|---|---|
| mean R2 − SPY TR | **−0.59** | −1.03 | −0.72 |
| median | −2.17 | −2.44 | −3.13 |
| trades beating SPY | 43 % | 42 % | 42 % |
| A2 vs matched stocks (descriptive) | +0.15 | +0.30 | +1.18 |

- First test failed: MINE −0.59 < +0.5 → STOP.
- Pooled −0.81, block bound −1.23, positive in 5/18 years.
- Every family is negative in every window:
  - CF: −0.38 / −0.90 / −0.68;
  - RS: −0.72 / −1.15 / −0.29;
  - DR: −0.59 / −1.10 / −0.79.

**H2 — account vs SPY TR (median of 50 paths, %/yr)**

| | MINE | VERIFY | HOLDOUT |
|---|---|---|---|
| SPY TR CAGR | 4.79 | 16.19 | 12.10 |
| account CAGR | 3.29 | 13.46 | 9.28 |
| excess | **−1.50** | −2.74 | −2.82 |
| paths beating SPY | 8/50 | 2/50 | 10/50 |
| placebo excess (random eligible stocks) | −2.42 | −5.07 | −4.97 |
| maxDD account / SPY | −58.2 / −55.2 | −36.8 / −33.7 | −24.2 / −24.5 |

First test failed: MINE −1.50 < +1.0 → STOP.

**Reading.**
- The edges still beat random stocks: the account is +0.9…+2.3 %/yr better than the placebo, and A2 is positive.
- The stocks the edges pick (mostly small and mid caps under the Book exit) lag SPY by more than that over the same days.
- So each satellite dollar costs about 0.6–1.0 pp per trade versus leaving it in SPY.
- 2023 and 2025 are the clearest cases: account +12 / +3 vs SPY +26 / +18.
- This confirms MARKET_NEUTRAL and LARGECAP on the corrected universe: stock-picking from these edges does not beat SPY.
