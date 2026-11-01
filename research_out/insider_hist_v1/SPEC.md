# INSIDER_HIST_V1 — sealed spec (2026-11-01, user "ki, daamtkice da daiwye")

When insiders buy their own stock on the open market, does the stock beat comparable stocks afterwards?
Data: SEC Insider Transactions Data Sets 2006 Q1 → 2026 Q1 (Form 4/4A, non-derivative table, TRANS_CODE "P",
acquired). Known on the FILING_DATE; **signal bar = the first session strictly after the filing date** (its close is known),
entry at the next open (Book21 trail_v2, all costs). Join on ISSUERTRADINGSYMBOL as filed → Book21 rows_of("sym").
Insider = owner with relationship Director or Officer (10 %-owner-only and "Other" excluded).

## Candidates (fixed before any outcome)
- I1 CLUSTER — ≥ 2 distinct insiders with P purchases filed within 30 calendar days, summed value ≥ $100k; the event is the
  filing that first completes the cluster (one event per ticker per 30 days).
- I2 CEO/CFO — an officer whose title contains CEO / Chief Executive / CFO / Chief Financial / President buys ≥ $50k (one filing).
- I3 BIG — one insider's purchase ≥ $1M, or ≥ 10 % increase of the shares owned (owned_after / (owned_after − shares) − 1 ≥ 0.10).
- I4 DIP BUY — an I1 or I2 event while the close is ≥ 20 % below its 252-bar high.
- H5 BOOSTER — inside the RANK_POOL pool (registry long setups 2006-21): candidates with an I1 cluster filed in the prior
  30 calendar days vs the other candidates of the same day.

## Measuring unit
Primary SX = R2 − mean R2 of every eligible bar on the same day × ADV$ quintile × price band × ATR quintile (SIZE_VS_TRAP_V1).
A2 reported too. Windows (purged): MINE 2006-01-03..2012-12-31, VERIFY 2013-01-02..2021-12-31, HOLDOUT 2022-01-03..2026-06-30
(filings ≤ 2026-03-31). Placebo: same tickers on random other eligible days (±250 bars, 200 draws).

## T0 (MINE) — STOP if no I1-I4 has mean SX ≥ +0.3.
## Main (k = 5, α = 0.05/5, judged on MINE ∪ VERIFY)
SUPPORTED: SX ≥ +0.5, block bound > 0, MINE > 0 and VERIFY > 0, ≥ 11/16 years > 0, max year share ≤ 0.25, ≥ 200 days,
≥ 100 tickers (H5: the same-day contrast pooled-vs-rest ≥ +0.5 with the same rules). WEAK: ≥ +0.3 and day bound > 0. Else NULL.
Reported: price bands, ADV quintiles, insider SELLS (code S) descriptively. The 2027-06-01 insider forward read is separate
and untouched. Nothing enters the Brain without the user's ✅.
