# REGIME_ANALOG_V1 — sealed 2026-11-07 (Protocol v2.1)

**Question.** The user objects that a pooled 20-year verdict is a logical error, because markets change. The test asked here is narrower: **does the signal work in markets like today's?**

**Today's regime.** Measured on 2026-10-28 as 20-day means:
- SPY +5.9 % above its EMA200;
- calm (vol 0.62 %/day);
- median ATR 3.2 %;
- momentum factor −9.4 %, i.e. rotation (last quarter's losers beat its winners);
- breadth 49 %, i.e. a narrow market.

**Analog days.**
- Each variable is z-scored. ANALOG is the 20 % of 2004-21 days closest to today: 879 days in 24 episodes, mostly 2006, 2012, 2014-16, 2018 and 2019.
- FAR is the 50 % of days farthest from today.

**Signals (k = 6, α = 0.05/6, booster +).** HB15, G3-gap, Washout, T1-CapBounce, D+L1, Atomic. Coil-Floor is a control and is not counted in k.

**First test.**
- Everything STOPs if ANALOG has fewer than 5 episodes.
- A signal STOPs if its MINE-ANALOG mean is below +0.25, or if it has fewer than 30 fires there.

**Bar.**
- SUPPORTED requires all of:
  - ANALOG mean ≥ +0.5;
  - block bound > 0;
  - both MINE-ANALOG and VERIFY-ANALOG > 0;
  - ≥ 60 % of episodes positive;
  - ≥ 150 days and ≥ 100 tickers.
- **Label.** REGIME_SPECIFIC if the result beats the 95th percentile of 200 placebo masks (the analog calendar circularly shifted by ≥ 250 days). Otherwise GENERAL.

**Not measurable.** 2022-26 cannot be measured here, because the 20-year fire table ends on 2021-09-30.
