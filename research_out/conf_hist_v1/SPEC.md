# CONF_HIST_V1 — the CONF score on 20 years · SEALED 2026-10-30

User 2026-10-30: asked for the CONF row's logic, then "modi gaakete" → plan approved "ki". Committed before any outcome.

**What CONF is.** backend/conf_score.py, unchanged.
- The cells are the 798 deduplicated dual-gate pairs in data/allpairs_qualified.csv (675 BEAR, 123 BULL).
- Each cell's weight `ps` is its 2021-26 path-sim excess.
- Score = the sum of per-feature-best BULL weights + the sum of per-feature-best BEAR weights.
- Live colour bands: ≥ 10 top, ≤ −17 bottom.
- The cells were selected on 2021-26, so 2004-20 is out of sample. CONF_OOS_V1 had found the bottom tail holding and the top tail not.

**Build.**
- The CONF core score for every stitched 1D bar: hist DB ≤ 2021-12-31 + production DB ≥ 2022-01-01, universe ≠ index, one row per (ticker, date).
- Inputs are the same columns and coalescing as main.py's live path. EMAs are computed per ticker over the stitched series. The cells and weights are frozen.
- Parity check before any outcome: for 5 production tickers, the build must equal the live /api/bar_signals `conf` on 2026 bars (|Δ| ≤ 0.1 on ≥ 99 % of bars where either side is non-zero).
- Bars are joined to the Book2 frame (bars_hist_2026) on (ticker, date) with the shape check (c/o and h/l within 1e-3). A2 is the next-open Book2 trail_v2 excess vs the matched set.
- Windows (purged in_window): MINE 2004-01-02..2012-12-31 · VERIFY 2013-01-02..2021-12-31 · HOLDOUT 2022-01-03..2026-10-28. HOLDOUT is in-sample for the cells, so it is descriptive only.

**Deciding first test (MINE).** Let U = all eligible bars. STOP, with all NULL, if both:
- mean A2[CONF ≤ −17] − mean A2[U] > −0.5;
- mean A2[CONF ≥ 10] − mean A2[U] < +0.5.

**Hypotheses** (k = 3, α = 0.05/3; MINE ∪ VERIFY):
- H1 veto: A2[CONF ≤ −17] − A2[U] < 0.
- H2 booster: A2[CONF ≥ 10] − A2[U] > 0.
- H3 ranking.
  - Bins: CONF decile cuts from MINE U, with tied cuts merged.
  - PASS requires all of:
    - top bin − bottom bin ≥ 1.0 pp in MINE and in VERIFY;
    - Spearman(bin, mean A2) ≥ 0.6 in both;
    - contrast block bootstrap bound on top − bottom > 0.
- H1 and H2 use a contrast stationary block bootstrap over event days (mean block 20). SUPPORTED requires all of:
  - |Δ| ≥ 0.5 on the claimed side;
  - bound beyond 0;
  - MINE and VERIFY on the claimed side;
  - ≥ 12/18 years;
  - max year share ≤ 0.25;
  - ≥ 200 days and ≥ 100 tickers.
- WEAK = |Δ| ≥ 0.3 with the iid-day bound beyond 0. Else NULL.

**Reported, descriptive only.**
- The CONF distribution (share = 0, ≤ −17, ≥ 10) by era.
- The bin ladder per window.
- Price bands.
- Edge-book fires (research_out/edge_hist_v1/fires.parquet, 2004-21) split by CONF ≤ −17 vs not: the veto's effect on the core book.
- The HOLDOUT.

**Consequence:** none automatic; any gate or display change is the user's decision.
