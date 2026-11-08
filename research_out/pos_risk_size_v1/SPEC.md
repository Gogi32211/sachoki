# POS_RISK_SIZE_V1 — sealed 2026-11-08

**Question.** Does a position size inverse to the stock's volatility give a better Edge account (Sharpe, maxDD) than equal 10 % slots? Is it the match of size to volatility that helps, rather than just varying the sizes?

**Engine.** REGIME_EXPO_V1, unchanged except for the size:
- 10 slots, one position per ticker, sector ≤ 40 %, 15 bp each side;
- Book exit (−15 % hard stop + ATR×12 trail), daily mark-to-market;
- the 30 hist Edge setups, 2004-21. The 2022-26 EDGEP prod run is descriptive.

**Arms.**
- **BASE:** every position = booked / 10.
- **R1_INV_ATR:** position = booked / 10 × min(0.0269 / ATR%, 2).
  - ATR% = ATR14 / close at the fire bar.
  - 0.0269 = median ATR% of the 2004-12 candidates (no outcomes read).
  - Gross invested never exceeds 100 %.

**Runs.**
- 50 paired runs: 10 seeds × 5 start offsets.
- Placebo: R1's weights permuted randomly across candidates, 10 permutations × 10 seeds.

**First test.** If R1 beats BASE on Sharpe in < 25/50 MINE runs, STOP.

**Bar.**
- **BETTER**, in both MINE (2004-12) and VERIFY (2013-21):
  - Sharpe better in ≥ 40/50 paired runs;
  - median maxDD improvement ≥ +3 pp;
  - real median Sharpe change above the placebo's 90th percentile.
- **WORSE:** Sharpe lower in ≥ 40/50 runs in both windows.
- Else **NO_CLEAR_DIFFERENCE**.

**Descriptive.** Crises (GFC, 2008, 2009, COVID, 2020, 2022), yearly returns, gross invested share, share of value in < $21 names, SPY up / down days.
