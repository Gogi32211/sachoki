# SECTOR_CYCLE_SPY_V5 — 0/2 STOP

Seal a41711cc496848f0 (commit 25ea3d1e). Verdict: **0/2 — both hypotheses STOP at the first test.**
The first test required a MINE excess CAGR ≥ +1.0 %/yr over SPY total return.

The test is the user's sector cycle: accumulation → breakout in a sector → buy that sector's 5 best stocks → sell at the end of the run.
Rules, windows and sector logic are the same as V3. The only change is that idle money sits in SPY TR instead of cash.

| | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 | ALL |
|---|---|---|---|---|
| SPY TR CAGR | 4.79 | 16.19 | 10.59 | 10.54 |
| H1 A_big5 CAGR / excess | 3.81 / **−0.98** | 11.83 / −4.36 | 14.19 / +3.60 | 9.19 / −1.35 |
| H2 B_big5 CAGR / excess | 3.74 / **−1.05** | 15.23 / −0.96 | 9.88 / −0.71 | — |
| D_A_index (sector index, descriptive) | +0.76 | −7.31 | +0.32 | — |

Block bound on the monthly excess (pp): H1 −0.40, H2 −0.29.

- **Trades vs SPY over the same days:**
  - H1: 273 trades, mean +0.64 % vs SPY +0.74 %; 40 % of trades beat SPY.
  - H2: 471 trades, mean +0.05 % vs +0.90 %; 36 % beat SPY.
- **By sector:**
  - H1: Energy is +3.5 pp; Materials (−3.1) and Real Estate (−2.1) are negative.
  - H2: only Technology is positive (+3.8 pp, n = 19).
  - All post-hoc.
- **Crises:**
  - 2008: −34 vs SPY −36.
  - COVID: −35 vs −34.
  - 2022: H1 +4.6 and H2 +11.1 vs SPY −18.6. This is the only real gain, and it is one year inside HOLDOUT, which was designed on 2022-26.
- **Time in a sector:** about half the time (48–51 %); the rest is SPY.
- **Conclusion:** the sector breakout picks are, on average, worse than SPY over the same days. Holding idle money in SPY removes the cash drag of V3 but does not create an edge.
