# FLOOR_REPEAT_RS_V1 — spec (sealed 2026-12-14; plan approved by the user "ki, daiwye")

**Question.** The user's picture, taken from PLTR 2026-07-31 and ENVA 2026-05-29 and written as rules — a green day at a tested
floor, repeated absorption marks, relative strength held — does it beat the market (H1) and does it add anything to what we
already use, RS held + a green day (H2)?

## Data contract
- Book21 stitched frame 2004-01-02 … 2026-10-28, ok rows (14,331,216); marks from the analytics lake, frame-to-lake match 100.0 %.
- check_frame.py --features on data/flags.parquet (2026-12-14): **PASS**, no warnings — one row per (sym, d), 12,242 symbols, no
  outcome-like column. The last ok date is 2026-10-02 because an ok row needs its 60-bar horizon (right edge handled by Book21).
- Knowability: every input is at or before the close of t (rolling windows end at t; C:rs is the lake's causal state); entry is
  the next open. `features.py` reads no return.
- The floor uses the 20-bar lowest low *including* t — a level known at the close of t, not a pivot stamped later.
- User examples under these rules: ENVA 2026-05-29 passes all four; ENVA 2026-03-31 passes all four (REP through T9 + L43);
  PLTR 2026-07-31 fails only RS; ENVA 2025-11-28 fails FLOOR (price in the upper part of the range) and REP.

## Rules
| condition | rule | ok rows passing |
|---|---|---|
| GREEN | close > open | 49.7 % |
| FLOOR | ≥ 2 of the last 10 bars with low ≤ lo20 + 0.5 × ATR14; close in the lower half of the 20-bar range | 27.6 % |
| REP | ≥ 2 of the last 10 bars carry L34, T9 or L43 | 36.3 % (L34 / T9 only: 25.4 %) |
| RS | lake C:rs = 1 for ≥ 21 consecutive bars | 31.1 % |
| **FULL** | all four | 194,561 rows · 7,010 tickers · 5,572 days (2004-12 79,569 · 2013-21 79,306 · 2022-26 35,686) |

## Tests (k = 2, α = 0.025 one-sided)
- **H1_FULL_vs_MARKET** — market excess M of FULL rows (entry next open, Book exit).
- **H2_FULL_vs_RS_GREEN** — x = M(FULL row) − mean M of rows with RS and GREEN that are not FULL, same date × price band × ATR
  quintile (≥ 3 rows; pool 2,056,730).

**First test.** Per hypothesis STOP if the MINE (2004-12) mean is < +0.19.
**Windows.** MINE 2004-01-02 … 2012-12-31 · VERIFY 2013-01-02 … 2021-12-31 (60-bar purge) · HOLDOUT 2022-01-03 … 2026-10-28, reported.
**Bar.** verdict_v3 on the pooled window: SUPPORTED = mean ≥ +0.19, block bound > 0, ≥ 200 days, ≥ 100 tickers, and both halves
positive (otherwise WEAK). WEAK = mean ≥ +0.095 and day bound > 0. Else NULL.

## Descriptive
Each condition alone · FULL without each condition and FULL minus it · REP with L34 / T9 only · price bands · mean vs median ·
top-20 tickers removed · equal weight per day · by year · HOLDOUT.
