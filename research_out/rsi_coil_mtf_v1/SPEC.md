# RSI_COIL_MTF_V1 — sealed 2026-11-12 (k = 1, α = 0.05)

**Question.** Does a 1H or 15m RSI state separate good from bad RSI_COIL_RETEST_V1 signals? The signals are 1D 35-70 coil, push, retest, 2nd reclaim of 50.

**Six filters, fixed in advance.**

| filter | side |
|---|---|
| F1 1H RSI at the signal close ≥ 60 | + |
| F2 1H < 50 | − |
| F3 15m ≥ 60 | + |
| F4 15m < 50 | − |
| F5 min 1H RSI over the 1D retest days ≥ 35 | + |
| F6 that min < 25 | side from MINE |

**Design.**
- MINE 2004-12 picks the filter with the largest side·Δ, where Δ = M(with) − M(without).
- STOP if it is < +0.25.
- VERIFY 2013-21 confirms that one filter: SUPPORTED at Δ ≥ +0.19 with block bound > 0, ≥ 200 days and ≥ 100 tickers.
- No HOLDOUT (intraday ends 2021).

**Seen before.** 1H/15m added ≈ 0 in STATE_LEVEL_FAIR, HB15 and MTF-echo. The VERIFY MDE is about 0.25-0.5.
