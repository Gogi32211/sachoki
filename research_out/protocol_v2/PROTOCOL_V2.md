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

## v2.1 — ended series (2026-10-30, user-approved after DELIST_V1)

| # | issue | v2 | measured (research_out/delist_v1) | v2.1 |
|---|---|---|---|---|
| 6 | signals in the last 60 bars of a series that ends (delisting, rename, deal) | not eligible (61 bars ahead required) | 1.5 % of liquid bars dropped; mostly deal-like (A2 +3.2), other ends (+0.9) and renames (+0.6); distress only 1,832 bars; every result moves ≤ 0.03 pp | **eligible**, with exit at the last known close. A series still trading at the data end (last bar within 10 sessions of the frame's last date) stays right-censored. |

- **Use:** `from book2 import Book21` for every new study.
- `Book2` (or `Book2(..., ended_ok=False)`) stays for reproducing studies sealed before 2026-10-30.
- Common bars have identical R2. Only the eligible set and the cell means change: the edge core is +0.45 → +0.47.
- **Renames stitched (2026-10-30, user "unda gadavabat"):** Book21 reads `bars_hist_2026_stitched.parquet` (delist_v1/stitch.py).
  - 1,056 rename links are joined into 994 chains. The links come from the SEC CIK or from price continuity; a link is stitched only if the price gap at the rename is ≤ 10 %.
  - The other 636 links had a price jump (likely a reverse split or a false price match) and stay as separate series.
  - ATR, RSI and avg-vol are recomputed with build.py's formulas (parity 0.0 on unstitched series).
  - Columns: `ticker` = chain id, `series` = original series id, `sym` = the raw symbol of the day. Join external data with `Book21.rows_of("sym", syms, dates)`.
  - Effect: +688 eligible bars; edge core 2004-12 +0.466 → +0.470, 2013-21 +0.470 → +0.472. META on 2022-06-09 continues FB's RSI (42.4) instead of restarting.
