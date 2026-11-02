# SHELF_BREAK_V1 — heavy-volume horizontal ceiling: attack, break, retest (sealed 2026-11-02, k = 3)

**Origin:** AXTI, chosen by the user after the run had already happened.
- **The ceiling:** $2.45-2.55 for 12 months, with 29 rejections. Several of them came on heavy volume (2024-11-01, 2025-02-19/20, 2025-06-12, 2025-07-09/10).
- **The break:** 2025-08-20/22.
- **What followed:** +5,600 % to $143 (2026-05-26).

This test counts every such ceiling, including those that never broke.

**Detector:** `detect.py`, frozen with this spec. Everything is causal, and every entry is the next open.

**What counts as a ceiling at bar t** (the window is the 250 bars before t):
- ≥ 5 bars have a high within ±0.5 ATR of bar t's high.
- First to last touch spans ≥ 60 bars.
- ≤ 1 close above the top in the last 120 bars.
- ≥ 2 touches had volume ≥ 2 × the 20-day average.
- It is a fresh approach: the 3 prior highs were below the zone.

**Arms (one-sided, α = 0.05/3):**
- **(a) ATTACK:** a fresh approach to a qualifying ceiling that closes at or under its top. The entry comes before any break.
- **(b) BREAK:** the first close above the top of a ceiling that qualified within the last 120 bars.
- **(c) RETEST:** within 20 bars after (b), the first bar that comes back to ≤ top + 0.25 ATR and closes ≥ the level's bottom.

**Measurement**
- Estimand: mean A2 (Book21). A2 is already the excess over the matched opportunity set: same date × price band × ATR quintile.
- Windows: MINE 2004-12 and VERIFY 2013-21, both purged. 2022-26 is reported but descriptive only, because the idea came from a 2025 chart.
- First test: an arm stops if its MINE mean is < +0.25 pp.
- Bar: `verdict_v2` (SUPPORTED / WEAK / NULL).

**Descriptive only** (reported, never used for the verdict):
- the volume gate inverted (a0 / b0 / c0)
- touch-count bins
- shelf-share terciles
- price bands
- the first attack per ceiling
- median and win rate
- right-tail share (R2 ≥ +50 %)

**Prior nulls this test sits next to:**
- Zone-retest mirror on broken resistance: −0.89.
- VBB_RETEST_V1: 0/8 for volume-peak body zones.
- Auto-trendline cross-above: no edge.
- V3-A major breakout: NULL.
- Zanger flag breakout: NULL.

**What is new here:** a horizontal ceiling that was attacked many times on heavy volume over months.
