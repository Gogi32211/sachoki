# SI_VETO_V1 — sealed spec (2026-11-01, user "ki, N4 daamtkice da daiwye")

Does short interest on our long candidates predict the trade against size-matched comparable stocks?
High days-to-cover (DTC) / a rising SI = shorts know something (veto)? Low DTC = clean (booster)?

## Data and timing (no look-ahead)
FINRA short interest via Massive, /Volumes/QUANT_RESEARCH/source_data/short_interest/si.parquet, settlements 2017-12-29 →
2026-10-15. A report is usable on bar d only if its `known_from` (settlement + 12 days) is STRICTLY before d, and it is the
newest such report, at most 31 calendar days old. Rows with avg_daily_volume ≤ 0 or DTC ≥ 999 are dropped.
DTC quintiles: per settlement date, across all tickers of the price frame that have a report. ΔSI = SI / previous report's SI
− 1 (previous settlement ≤ 20 days earlier); quintiles the same way.

## Pool (candidates)
Bars where a registry long setup fired: 2018-01-10..2021-09-30 from edge_hist_v1+v2 fires (same setup filter as
SIZE_VS_TRAP_V1); 2021-10-01 → from udn_confirm_v1/edge_fires.parquet (the live edge_replay frame; slightly different setup
list — noted, not adjusted). One row per ticker-day. Signal bar = the fire bar; entry next open (Book21 trail_v2, all costs).

## Measuring unit
SX = R2 − mean R2 of every eligible bar on the same day × ADV$ quintile × price band × ATR quintile (SIZE_VS_TRAP_V1).
Windows (purged 60-bar horizon): MINE 2018-01-10..2021-12-31, VERIFY 2022-01-03..2024-12-31, HOLDOUT 2025-01-02..2026-10-28.

## T0 (MINE) — STOP if |SX(DTC Q5) − SX(DTC Q1)| < 0.3 AND |SX(ΔSI Q5) − SX(ΔSI Q1)| < 0.3 among candidates.
## Main (k = 3, α = 0.05/3, judged on MINE ∪ VERIFY; HOLDOUT must have the same sign)
- H1 DTC VETO — candidates in DTC Q5: SUPPORTED if SX ≤ −0.5, block upper bound < 0, MINE < 0 and VERIFY < 0, ≥ 5/7 years
  (2018-24) < 0, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, HOLDOUT < 0. WEAK: ≤ −0.3 and day upper bound < 0. Else NULL.
- H2 RISING-SI VETO — candidates in ΔSI Q5: the same rules.
- H3 LOW-DTC BOOSTER — candidates in DTC Q1: the mirror (≥ +0.5, lower bound > 0, …, HOLDOUT > 0).
## Controls (reported, decide the reading)
- the same quintile sorts on ALL eligible bars (universe): a candidate effect ≈ the universe effect = the general short-interest
  anomaly, not something about our signals;
- placebo: same candidate tickers on random other eligible days (±250 bars, 200 draws), MINE;
- price bands and ADV quintiles (DTC is partly a liquidity measure; SX is already ADV-matched).
Nothing enters the Brain without the user's ✅.
