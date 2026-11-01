# QUALITY_POOL_V1 — sealed spec (2026-11-01, user "ki, daamtkice da daiwye")

Does a company's QUALITY (from its filed financials) make a stock beat comparable stocks?
Data: SEC XBRL companyfacts (source_data/sec/companyfacts.zip, 2026-10-29). Annual figures only (duration 350-380 days, 10-K /
10-K/A), instants from the same filing; **known from the first session after `filed`**, carried forward as-of. CIK → Book21 series
via earn_stage0 earn_timing. Signs fixed by the literature, not by our data:
- Q1 gross profitability = GrossProfit / Assets ↑ (GrossProfit, else Revenues − CostOfRevenue / CostOfGoodsAndServicesSold)
- Q2 operating profitability = OperatingIncomeLoss / Assets ↑
- Q3 accruals = (NetIncomeLoss − NetCashProvidedByUsedInOperatingActivities) / Assets ↓
- Q4 leverage = Liabilities / Assets ↓
- Q5 asset growth = Assets / Assets one fiscal year earlier − 1 ↓
- QUALITY = mean of the five signed cross-sectional percentile ranks (≥ 3 of 5 present).
Outcome SX = Book21 R2 − mean R2 of the same day × ADV$ quintile × price band × ATR quintile (SIZE_VS_TRAP_V1).
Windows (purged): MINE 2010-01-04..2015-12-31, VERIFY 2016-01-04..2021-12-31, HOLDOUT 2022-01-03..2026-06-30.
Universe for the cross-section: eligible Book21 bars on the FIRST session of each month with a QUALITY value.

## T0 (MINE) — STOP if the mean monthly rank-IC(QUALITY, SX) < 0.02 or fewer than 4/6 years share its sign.
## Main (k = 3, α = 0.05/3, judged on MINE ∪ VERIFY)
- H1 POOL FILTER — RANK_POOL pool candidates (registry long setups, 2010-2021-09) in the top QUALITY tercile (tercile of the
  day's whole eligible cross-section) minus bottom-tercile candidates of the same day.
- H2 STANDALONE — monthly top QUALITY quintile mean SX (each event vs its size-matched cell).
- H3 COMPOSITE vs the best single Q (monthly top-quintile SX difference).
SUPPORTED: ≥ +0.5, block bound > 0, MINE > 0 and VERIFY > 0, ≥ 9/12 years > 0, max year share ≤ 0.25. WEAK: ≥ +0.3 and day bound > 0.
Placebo: QUALITY shuffled within each date (200) → IC p95. Descriptive: each Q's IC, ADV quintiles, a sector-demeaned rerun
(current sector map). Nothing enters the Brain without the user's ✅.
