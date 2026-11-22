# P89_P34_RECLAIM_V1 — sealed 2026-11-22 (k = 2, α = 0.025 one-sided, side +)

**Event.** The first P34 (open < EMA34 < close) 1-10 bars after a P89 (open < EMA89 < close), no P89 on the same bar. Entry next open, Book60.
- **H1** vs all eligible bars, cell = day × band × ATR-q × ret60-q (trend vs trend).
- **H2** vs P34 bars with no P89 in the prior 10 bars (does the fresh P89 add?).

**Universe.** liquid-500 decides; full universe = robustness. **Windows.** MINE 2004-12 seen (+0.62) → reported only;
**VERIFY 2013-21 decides**; HOLDOUT 2022-26 descriptive.

**First test.** (a) ≥ 80 % overlap with EMA34_89_V1 H2/H3 first bars → STOP. (b) VERIFY H1 < +0.19 or < 200 days → STOP.

**Bar.** SUPPORTED: ≥ +0.5, block bound > 0, median > 0, drop-top-3 > 0, ≥ 6/9 years, ≥ 200 days, ≥ 100 tickers. WEAK: ≥ +0.19 and
day bound > 0. Descriptive: bands, P89 age, zone in/out, day-mean, top-20 removed, +50 bp hurdle. No Brain change.
