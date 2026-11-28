# E1_COND_V1 — sealed 2026-11-29 (k = 3, α = 0.0167)

**Question.** Within E1 events, which conditions improve the outcome? Each test compares the arm with the rest of E1 in the same window.

| test | arm | rest of E1 |
|---|---|---|
| H1 | 60-day return before the report ≤ 0 | > 0 |
| H2 | reaction-day volume ≥ 3× the prior 20-day average | < 3× |
| H3 | SPY > EMA200 | SPY ≤ EMA200 |

**Windows.** MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive).

**Rule.**
- **STOP** if MINE < +0.19.
- **SUPPORTED** needs all of:
  - pooled ≥ +0.19;
  - block bound > 0;
  - VERIFY > 0;
  - each group ≥ 200 event days and ≥ 100 tickers.

**Descriptive only.** BMO / AMC timing and price band (both seen before).

**Honesty.** E1 overall is seen; these three splits are not.
