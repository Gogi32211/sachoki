# ZONE_SPRING_UPCTX_V1 — sealed 2026-11-22 (k = 2, α = 0.025 one-sided)

**Question.** A zone-v2 DOWN exit (close < box lo − 0.5 ATR) that closes back inside the box within 5 bars, in an **UP-context** zone
(at Z0: close > EMA200 and +20 % in 120 bars) — bought at the next open, Book60 market-excess. Booster (+).

- **H1** vs in-box rows of the same up-context zones (cell = year × band × ATR-q × $vol-q).
- **H2** vs the same spring in down / neutral-context zones (does context add?).

**Prior.** MINE 2004-12 already seen for a near-identical arm (zone_4type/fakeout.py: vs in-box +0.41 all, REACC +0.34, DIST +0.14)
→ MINE reported only. **VERIFY 2013-21 decides.** HOLDOUT 2022-26 descriptive.

**First test.** (a) overlap with SPRING1M reclaims ≥ 80 % → STOP (redundant). (b) VERIFY H1 < +0.19 or n < 300 → STOP.

**Bar (VERIFY).** SUPPORTED: mean ≥ +0.5, block bound > 0, median > 0, drop-top-3 > 0, ≥ 6/9 years, ≥ 60 days, ≥ 50 tickers.
WEAK: ≥ +0.19 and day bound > 0. Else NULL.

**Descriptive.** subtypes REACC / DIST / UP_MIXED, weak / strong exits, bands, liquid-500, lag 1-2 vs 3-5, raw Book60.
No Brain change without the user's ✅.
