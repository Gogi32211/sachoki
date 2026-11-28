# E1_PRE2013_V1 — sealed 2026-11-29 (k = 2, α = 0.025)

**Event.** E1 = an earnings reaction of ≥ 2.95 ATR over SPY on the reaction session. Buy at the next open and hold to the Book exit.

**Window.** 2004-12, years EARN_E123_V1 never measured. Same frame, same cut, same exit as that study.

**Tests.**
- **H1:** E1 vs the same-day market (market-excess M).
- **H2:** E1 minus a same-size shock without an earnings report.

**Windows.** MINE 2004-08 · VERIFY 2009-12.

**Rule.**
- **STOP** if MINE < +0.19.
- **SUPPORTED** needs all of:
  - pooled ≥ +0.19;
  - block bound > 0;
  - VERIFY > 0;
  - ≥ 200 event days and ≥ 100 tickers.
- **WEAK** needs ≥ +0.095 and a day bound > 0.

**Seen before.** The SYSTEM_V1 E1-only account on 2004-12 (Sharpe 0.21 vs placebo 0.11). Per-event outcomes were never computed.
