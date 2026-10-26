# Protocol v2 — the measuring unit after the external review (2026-10-26)

| # | review point | what the code did | measured | v2 |
|---|---|---|---|---|
| 1 | VERIFY / HOLDOUT overlap | dates did not overlap (VERIFY ended 2021-09-30, holdout began 2021-10-04), but **outcome windows did**: a trade entered in late 2012 / late Sept 2021 runs up to 60 bars into the next window | — | **purge**: an event belongs to a window only if its whole 60-bar horizon ends inside it (`Book2.in_window`); windows MINE 2004-12, VERIFY 2013-2020, HOLDOUT 2021-26 |
| 2 | serial dependence | trade-level tests used day-clustered bootstraps (cross-section only); account / timing tests already used stationary blocks | — | **stationary block bootstrap** (mean block 20 trading days) on day sums decides; day-cluster bound reported beside it (`block_bound`) |
| 3 | control breadth / noise | control = cell mean (date × band × ATR quintile) of a 1-in-40 random-phase sample: **median 4 controls per cell, 60 % of cells < 5** | — | **full opportunity set**: cell mean over every eligible bar — median **120** per cell, 1.6 % < 5 (`Book2.A2`). Name: *excess vs matched opportunity set*, not alpha. Sector / beta / momentum / earnings are context controls per study |
| 4 | intrabar trail order | the peak was raised with bar q's high, then bar q's low was tested against it | exit changed in **0.04 %** of trades; per-setup Book.adj **≤ 0.02 pp**, 0 / 97 sign flips (intrabar_check.out) | stop tested against the trail of the peak **before** bar q; peak raised after (`trail_v2`) |
| 5 | global multiplicity | each study corrected for its own k only | ledger: **99 sealed experiments, Σk = 266** (LEDGER.md; studies outside research_out not yet included) | every PASS is read against the ledger; `ledger.py` regenerates it |

**Verdict v2 (`verdict_v2`)** — SUPPORTED requires mean ≥ +0.5 pp, block bound > 0 at the corrected α, ≥ 12 / 18 years with the sign,
VERIFY sign = MINE sign, ≥ 200 unique days, ≥ 100 tickers, no single year > 25 % of the summed yearly edge; reported with
median year, worst year and worst 3-year block. Book.adj stays the canonical scale; 5 / 10 / 20-bar adj are separate sealed estimands.
