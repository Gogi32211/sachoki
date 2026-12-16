# COIL_UP_V1 — oscillator compression at the floor → first exit UP

Plan approved 2026-12-16 ("ki, daluqe da gaushvi"). Protocol v3, k = 2, α = 0.025 one-sided, seed 20261124.

## Why this universe
This is the post-hoc cell of COIL_SPRING_V1 (seal 3a3b70b78d5d86b8). Its liquid-500 'up' group read M +1.06 / +0.99 / +2.34. Those numbers have been seen.
- **Decision:** on the unseen universe, i.e. Book21-eligible event bars that are not liquid-500 EVAL rows that day, and not in the point-in-time top 500 by close × avg_vol_20d.
- **Liquid-500:** descriptive here, plus a sealed forward read (fwd_read.py) from 2026-12-17.

## Data contract
- events.parquet: 52,990 rows · 8,207 chains · 2004-04-20 .. 2026-10-28 · 0 duplicate (tk, d) / row · PASS with warnings.
- WARN right-censoring after 2026-08-05: excluded by `bk.in_window` + `bk.ok`.
- All four RSIs are present on 61-87 % of frame rows per year. Both arms need all four on the start bar.
- Knowability is the same as COIL_SPRING_V1:
  - the last on-grid 1H/4H bar of the day;
  - the last completed week;
  - expanding own-history percentiles;
  - the event is stamped on the first close above the box top, and entry is the next open.
- Logic check: on AMD/SNAP/RIVN, the liquid 'up' events are identical to COIL_SPRING_V1's (5/5).

## Arms
| arm | definition |
|---|---|
| arm | start: ampP ≤ 5 & tangP ≤ 30 & pos60 < 0.2 (10-bar onset). First exit within 40 bars is a close > the 20-bar box top. |
| ctl | start: ampP ≥ 20 & pos60 < 0.2. Same first-up exit. |

## Tests
- **First test (gates both):** MINE 2004-12 mean M(arm, non-liquid) < +0.25 → STOP.
- **H1:** M vs the market. Placebo: same-day random non-liquid eligible floor rows, 200 draws.
- **H2:** M(arm) − mean M(ctl) in the cell month × ATR split (top-40 % ATR vs rest). Placebo: labels permuted within the cell, 200 draws.
- **SUPPORTED** needs all of:
  - VERIFY ≥ +0.19;
  - MINE > 0;
  - block bound > 0;
  - VERIFY > placebo p95;
  - ≥ 200 days and ≥ 100 tickers.
- **WEAK:** VERIFY ≥ +0.10 and day bound > 0.
- **Else NULL.**
- **Windows:** MINE 2004-01-02..2012-12-31 · VERIFY 2013-01-02..2021-12-31 · HOLDOUT 2022-01-03..2026-10-28 (descriptive).

## Forward (liquid-500, point in time)
- **Universe:** top 500 Book21-liquid bars by close × avg_vol_20d each day, events from 2026-12-17.
- **Interim:** read on or after 2027-12-20, descriptive.
- **Final:** read on or after 2028-12-18. FWD_CONFIRMED if mean M ≥ +0.19 AND the day-bootstrap bound (α 0.05) > 0 AND ≥ 60 arm events.
- **Windows:** interim events 2026-12-17..2027-09-15, frame ≥ 2027-12-17; final events ..2028-09-15, frame ≥ 2028-12-15.
- **Before reading,** rebuild the stitched frame (delist_v1/stitch.py) and re-run the frozen features.py. fwd_read.py asserts the hashes, the read date and the frame end.
- **Live changes:** nothing live changes without FWD_CONFIRMED and the user's ✅.

## Known weakness
- The cell was found post hoc.
- Non-liquid names share the market and era with liquid-500, so the two universes are not fully independent.
- Non-liquid names are smaller and noisier.
- Prior family: breakouts lose (ACCUM_HJW −0.22, ZONE_BREAK −0.31, SHELF_BREAK 0/3).
- ≥ 2022 intraday RSI restarts on 2022-01-03.
- The H2 cell is month × ATR split (top-40 % ATR vs rest).

## Review
Independent review 2026-12-16. Blockers fixed:
- stale hash;
- forward data path, with gates.

Should-fix applied:
- the decision universe also excludes PIT top-500 rows;
- forward universe wording;
- ATR label.
