# V15_TURN20_V1 — how much are the 💥15m colours / digits TURN bars, beyond the daily bar? · SEALED 2026-10-29

The user approved the plan ("ki, gaushvi") on 2026-10-29. The question is turn identification, not return: a turn is a pivot in either direction.

**Turn label.**
- Bar t is a 3-3 pivot low (low_t < the lows of t−3..t−1 and of t+1..t+3) or a 3-3 pivot high (the same with highs), within one series.
- This is a hindsight label: identification only.

**Bars.**
- bars_hist_2026.parquet, liquid (close ≥ 8, close × avg_vol_20d ≥ 3 M), finite ATR, with 3 bars on each side.
- Each bar is joined to the 15m O / C / M of its session (v15_all.parquet, Massive 1m), rounded to 0.1 like the app.

**Windows.** MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26, descriptive only.

**Colours, exact app definitions (lib/vol15.js V4).**
- Own norm: crel = C ÷ the median C of the previous 60 sessions (≥ 40).
- Own 70th percentile: oq, mq = the 70th percentile of O and of M over the previous 120 sessions (≥ 60).
- 🟦 b: O ≥ 4.5, M ≥ 3, and a light close. A light close is crel < 0.8, or C < 4 when there is no norm.
- 🩵 r: O ≥ oq, M ≥ mq, crel < 0.8.
- 🟪 f: Δ = M − C ≥ 0, not 🟨, crel < 0.8.
- 🟨 y: |Δ| ≤ 0.8 and |ΔO| ≤ 0.8.
- The flags are tested without priority, as in the 🎨 row.

**Digit tails.** O, M, C, Δ = M − C, ΔO = O − M, Δu = C − O. For each, ≥ MINE p90 and ≤ MINE p10.

**Tests.** k = 4 colours + 12 digit tails = 16.

**Measures, per test.**
- (1) The raw lift: the turn share of flagged bars ÷ the turn share of all bars.
- (2) **The in-cell lift (decides).**
  - O/E = observed turns ÷ the expected count under the daily-bar shape cell rates.
  - The shape cell is the close position (c−l)/(h−l) quintile × the range/ATR_{t−1} quintile × the volume/avg_vol_20d_{t−1} quintile × the gap class (< −0.5 %, ±0.5 %, > +0.5 %) = 375 cells.
  - Quintile cuts and cell rates are computed per window.

**Success.** In-cell lift ≥ ×1.10 in MINE AND in VERIFY, AND ≥ 14 of 18 years (2004-2021) with yearly in-cell lift > 1.

**Reported.**
- Pivot-low and pivot-high separately.
- A stricter cell adding location (pos in the 20-day range quintile × new 10-day low / high), descriptive.
- HOLDOUT, the share of days flagged, and a day-bootstrap 95 % interval.

**Consequence.** Display decisions are the user's.
