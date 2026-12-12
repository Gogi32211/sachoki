# EXPLOSIVE_BREAK_V1 — "explosive" ▭ zone exits on an unseen universe (sealed 2026-12-13, k = 1)

**Plan approved:** user 2026-12-13 "ki, daiwye am gegmit".

## Why a transfer universe
The rule comes from the BOX_RETEST_PATH_V1 runaway profile, built on liquid-500 exits 2004-26. That profile looked at every window
(runaway medians: dist 1.42 ATR, volume 1.46×). Liquid-500 history is spent for this question. The test therefore runs on liquidity
ranks **501-2000**, whose ▭ exits were first computed for this study. The liquid-500 rule continues as the sealed forward read
EXPLOSIVE_BREAK_FWD_V1.

## Events (features.py — no outcome read)
- **Universe:** Book21-eligible rows with point-in-time rank 501-2000 by close × avg_vol_20d.
- **Zone:** `box_causal`, run causally on the full chain history.
- **Event:** a drawn up exit (BOX_COOL 20) on a transfer day.
- **Arm:** explosive = close ≥ 1.4 ATR above the ceiling **and** volume ≥ 1.5× the previous bar's 20-day average.
- **Base:** every other up exit of the same universe.

## H1 (α 0.05 one-sided)
- **Statistic:** D = mean M2(explosive) − mean M2(other exits), plus the raw D.
- **Inference:** a joint calendar block bootstrap (mean block 20).
- **First test:** STOP if MINE 2004-12 D < +0.25.
- **SUPPORTED** needs all of the following on VERIFY 2013-21:
  - D ≥ +0.5;
  - raw D > 0;
  - block bound > 0;
  - ≥ 12/18 years with D > 0;
  - explosive arm ≥ 200 days and ≥ 100 tickers (2004-21).
- **WEAK:** VERIFY D ≥ +0.25 and day-cluster bound > 0. Otherwise NULL.

## Descriptive
- Components: distance-only, volume-only, neither.
- D by year, era and price band.
- HOLDOUT 2022-26.
- Explosive share of exits by year.

## Data contract (check_frame.py, 2026-12-13): PASS
- **Rows:** 66,371 events, 6,307 tickers, 2004-01-02 … 2026-08-03. Duplicate (ticker, d) rows: 0. 1,304-1,675 tickers per year.
- **Arm shares:** explosive 20.1 % (13.3 k) · distance-only 12.8 % · volume-only 21.5 %.
- **Explosive events per year:** 321-744. The fewest are in 2008.
- **Build:** 10,583 chains (24.3 M bars), box_causal, 3,884 s. No outcome column.
