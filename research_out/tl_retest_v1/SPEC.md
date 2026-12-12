# TL_RETEST_V1 — descending trendline break → retest → entry (sealed 2026-12-13, k = 2)

**Plan approved by the user on 2026-12-13** ("kargi gaakete kargebic da cudebic"). The user asked for good and bad cases together:
the study compares every break→retest event, never winners alone.

## Question
After an UP break of a descending 🧩 STRUCT v2 ╲ trendline (the line the app and the TV Pine draw), is buying the retest of the
broken line better than buying the break? And which combination of signals between the break and the retest separates good
retests from bad ones?

## Prior (why the bar is not low)
- Trendline cross-above was NULL in July 2026 (median −0.93 %, older detector). A raw retest was also flat.
- Box retest − box break: +0.32, WEAK. Quality box retest: +0.85, WEAK (BASE_RETEST_HIST_V1).
- STRUCT 1D marks ≈ market (STRUCT_MTF_V1). New here: the signal path between the break and the retest, and the entry
  comparison on the same events.

## Data and events (features.py — no outcome read)
- **Frame:** Book21 stitched 1D, 2004-01-02 … 2026-10-28.
- **Line:** a numba copy of `tl_lines` (upper side), parity 40/40 chains.
- **Break:** on a liquid-500 day. Within a chain, a break less than 20 bars after the previous kept break is skipped.
- **Status over bars b+1 … b+20:**
  - FAIL = a close below line − 0.5 ATR.
  - RETEST = from b+2 on, low ≤ line + 0.25 ATR and close > line.
  - NONE = neither.
- **Entries** (all at the next open of the decision bar):
  - E1 = break bar.
  - E2 = retest bar.
  - E3 = close above the retest bar's high within 5 bars (descriptive).
  - E4 = close above the break bar's high within 20 bars (descriptive).
  - E2L = a resting limit at the line + 0.25 ATR; it includes the fills that later fail (descriptive).
- **Features at the retest close:**
  - break bar: volume, close position, distance above the line, gap, line length, RSI, depth below the 1-year high;
  - pullback: bars, run-up, depth, volume vs the break bar;
  - retest bar: close position, volume, lower wick, RSI, penetration;
  - lake context: RS, SPY regime, EMA200 distance, ret60, dd60;
  - lake Superchart marks at the break bar, during the pullback and at the retest bar. 〰 FURIE families are excluded.

## Outcome and windows
- **Outcome:** M2 = Book-exit return minus the same-day mean of all eligible bars. This decides. Raw % is shown.
- **MINE** 2004-12 · **VERIFY** 2013-21 · **HOLDOUT** 2022-26, descriptive only.
- Membership is purged: the 60-bar horizon must end inside the window.

## Tests (α = 0.025 one-sided each)
**H1 — retest entry beats the break entry.**
- D1 = mean M2(E2) − mean M2(E1).
- Inference: a joint calendar block bootstrap, mean block 20.
- First test: STOP if MINE D1 < +0.25.
- SUPPORTED, all of:
  - pooled 2004-21 ≥ +0.25;
  - block bound > 0;
  - MINE and VERIFY > 0;
  - ≥ 12/18 years;
  - E2 ≥ 200 days and ≥ 100 tickers.
- WEAK: ≥ +0.125 and day-cluster bound > 0.

**H2 — a path combination separates good retests.**
- Selection happens on MINE only, over all conditions:
  - primitive terciles;
  - context values;
  - marks at B / P / R.
- Support: ≥ 5 % of events and ≥ 150 days.
- Beam: top-12 singles → top-12 pairs → triples. The highest MINE D2 wins.
- Placebo: the same selection on 100 within-year shuffles.
- First test: STOP if the selected score ≤ placebo p95.
- VERIFY decides, read once. SUPPORTED, all of:
  - D2 ≥ +0.5;
  - block bound > 0;
  - ≥ 12/18 years 2004-21;
  - combo ≥ 200 days and ≥ 100 tickers;
  - VERIFY ≥ 100 days.
- WEAK: VERIFY ≥ +0.25 and day-cluster bound > 0.

## Descriptive (no verdict)
- Status shares.
- All entry variants by window / year / era / price band.
- Paired E2 − E1.
- E1 by later status.
- Good-vs-bad profile: top vs bottom tercile M2, with primitives, context and marks.
- The combo on HOLDOUT.
- 12 chart examples from HOLDOUT: 6 good and 6 bad.

## Data contract (check_frame.py, 2026-12-13): PASS with 1 warning
- events.parquet has 46,489 rows (RETEST 24,496 · NONE 11,227 · FAIL 10,766) for 2,291 tickers, 2004-01-02 … 2026-09-25.
- Duplicate (ticker, d_b) rows: 0. Every year has 1-2 k events from 573-653 tickers.
- Lake row match is 100 % for both b and r, and the pullback rows are contiguous (100 %).
- Line parity vs `tl_lines`: 40/40 chains are identical.
- WARN "brk_rsi 100 % filled on each series' first 5 bars" does not apply here. The rows are events, not a series.
  - RSI comes from the frame's rsi_14.
  - A break needs a pivot at p ≥ 14 that is known at p + 14, so b ≥ 28 bars into the chain, which is past the RSI warm-up.
- No outcome column. The survivor check reports 99.8 % of keys ending more than 30 days before the data end. That is expected for a
  stitched frame with ended series, which Book21 keeps (v2.1).
