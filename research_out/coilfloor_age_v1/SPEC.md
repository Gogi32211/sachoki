# COILFLOOR_AGE_V1 — sealed 2026-11-28 (k = 3, α = 0.0167)

**Question.** Inside 🧊Coil-Floor fires, on stocks never used today (outside that day's liquid-500 and outside today's S&P 500), the study asks three things over 20 days:

| # | arm | compared with |
|---|---|---|
| H1 | young zone (10-59 days in range ≤ 35 %) | old zone (≥ 60 days), same day |
| H2 | fires when SPY > EMA200 | fires when SPY < EMA200, both measured against the market |
| H3 | RS-vs-SPY held > 60 days | RS below, same day |

**Windows.**
- MINE: 2004-12
- VERIFY: 2013-21
- HOLDOUT: 2022-26, descriptive only.

**Rule.**
- **STOP** if MINE < +0.19.
- **SUPPORTED** needs all of:
  - pooled ≥ +0.19;
  - block bound > 0 at α;
  - VERIFY > 0;
  - ≥ 200 days and ≥ 100 tickers.
- **WEAK** needs ≥ +0.095 and a day bound > 0.

**Honesty.** All three splits were seen on the liquid-500 in COILFLOOR_WHY_DESC (~30 cells). Coil-Floor as a whole was measured in the 20-year retest. Details are in spec.json.
