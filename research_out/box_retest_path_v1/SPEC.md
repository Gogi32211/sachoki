# BOX_RETEST_PATH_V1 — ▭ zone exit → retest: path signals and entries (sealed 2026-12-13, k = 1)

**Plan:** the user's "exla zonebis gargvevit igive gaakete" (2026-12-13) applies the approved TL_RETEST_V1 plan to the app's ▭
zones, with good and bad cases together.

## What is already known, and therefore NOT re-sealed
- BASE_RETEST_HIST_V1 (Bases detector):
  - retest − break, same family: VERIFY +0.32, WEAK;
  - quality retest: +0.85, WEAK;
  - a forward read is sealed as BASE_RETEST_FWD_V1.
- The retest-vs-break contrast is reported here **descriptively only**. A second seal of the same question would double-count it.
- FAKE_BREAK_V1 (the same exits): NULL for returns. TL_RETEST_V1 (descending trendline): 0/2 NULL.

## Events (features.py — no outcome read)
- **Source:** FAKE_BREAK_V1 exits_real.parquet, up & marked (drawn) exits of `box_causal` (the 🧩 ▭ detector).
  - Only as-of-t columns are read: row, up, marked, floor, ceil, tol, blen, hpct.
  - The outcome columns (k, ext, opp*, mfe20, mae20, ret20, A2_*) are never loaded.
- **Scope:** exit bars on liquid-500 days, 2004-01 … 2026-09: **22,939 exits**, 1,863 tickers.
- **Level:** the box ceiling.
- **Status over b+1 … b+20:**
  - FAIL = a close below ceiling − 0.5 ATR;
  - RETEST = from b+2, low ≤ ceiling + 0.25 ATR and close > ceiling;
  - NONE = neither.
- **Counts:** RETEST 12,320 · NONE 7,155 · FAIL 3,464.
- **Entries:** E1 – E4 and E2L, as in TL_RETEST_V1.
- **Features:** the TL ones, with box_h (height %) and box_len (bars) instead of line_len.
- **Marks:** lake marks at B / P / R, 1,972 atoms kept.

## H2 — the only sealed test (α = 0.05 one-sided)
- **Universe:** RETEST events with an eligible E2 entry and lake rows b … r.
- **Statistic:** D2 = M2 of E2 entries with the selected combination − M2 without it.
- **Selection on MINE 2004-12 only:**
  - conditions: primitive terciles · context values · marks at B / P / R present in 3-60 %;
  - support ≥ 5 % and ≥ 150 days;
  - beam: top-12 singles with day-cluster bound > 0 → top-12 pairs → triples; the highest MINE D2 wins.
- **Placebo:** 100 within-year shuffles of M2.
- **First test:** STOP if the selected score ≤ placebo p95.
- **VERIFY 2013-21 decides.** SUPPORTED needs all of:
  - D2 ≥ +0.5;
  - block bound > 0;
  - ≥ 12/18 years in 2004-21;
  - combo 2004-21 ≥ 200 days and ≥ 100 tickers;
  - VERIFY ≥ 100 days.
- WEAK: VERIFY ≥ +0.25 and day-cluster bound > 0. Else NULL.
- HOLDOUT 2022-26 is descriptive.

## Descriptive
- Status shares.
- Entries E1 – E4 and E2L by window.
- E2 − E1 with the joint calendar bootstrap, by window / year / band.
- Paired E2 − E1.
- E1 by later status.
- Good-vs-bad profile.
- The combo on HOLDOUT.
- 12 chart examples from HOLDOUT.

## Data contract (check_frame.py, 2026-12-13): PASS
- 22,939 rows, 0 duplicate (ticker, d_b) rows, 1,863 keys, 404-568 tickers per year.
- Lake rows matched 100 % for b and r; the pullback rows are contiguous.
- Frame rows were verified against the source (date and ticker equal for every row).
