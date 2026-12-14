# REVERSAL_ANATOMY_LTF_V1 — spec (sealed 2026-12-14; plan approved by the user "gaakete")

**Why.** REVERSAL_ANATOMY_V1 said "all our signals add +0.007 AUC". The user showed the Superchart rows TZ 4H / TZ 1H / TZ W / TZ M
and the daily arrows and asked whether they were in. They were not — the lake did not hold them. They are lake marks since today
(`research_out/tz_rows_lake`, 153 marks, 2004-26); this add-on asks the same question with them.

## Data contract
- Anchors (556,825) and placebo rows (2,231,720) are the REVERSAL_ANATOMY_V1 tables, unchanged (hashes pinned in spec.json).
- TZ rows come from the app's own arrow stores (nothing recomputed): daily arrows `tz_arrows` (hist 2004-20 + store 2021 →),
  TZ W / TZ M `tz_arrows_tf` (2004-17 built today with the app's function — 100.0 % code and arrow agreement with the app store on
  the 3,469,919 overlapping rows 2018 → — + store), TZ 4H / 1H `tz_arrows_intra` (hist 2004 … 2025-05 + store).
- Lake check after the append: N0.6 marks contract PASS; 153 marks, every one with 24 years of coverage; spot check on UBER
  2026-12-11 / PLTR 2026-07-31 / ENVA 2026-05-29 equals what the Superchart shows.
- **Source defect found by the pre-seal review and fixed before sealing.** In 2004-21 every recycled-symbol series (hist series id
  with `~`: MS, V, DAL, GM, MGM … — 2.6 % of liquid rows in 2006, 14.6 % in 2020) had NO daily, 4H or 1H arrow in the stores: the zone
  store joined the studio rows on the raw symbol instead of the series id, and the intraday history keyed its bars by the series id.
  ~44 % of the would-be "no arrow" control of 2013-21 was "no data". Fixed at the source (`zone_pcross_store/build.py`: +1,755,930
  lake rows with a T/Z code; `hist_arrows_rowscore.py`), then rebuilt: daily arrows 14.4 → 15.9 M coded bars, 4H / 1H +525 k arrow
  bars, both lake parts, the 153 lake columns, the atom store, these features.
- **Coverage flags** (so that "no arrow" never means "no data"): cov4 / cov1 / covd = the chain has a TZ 4H / TZ 1H / TZ 1D arrow mark
  on its last 250 bars up to t. Anchors covered on all three: 99.1 % (2004-12), **99.9 % (2013-21)**, 96.1 % (2022-26: tickers without
  1-minute files). Arms, controls and model rows are taken inside covered rows only.
- `check_frame.py --features` on `data/tz_flags.parquet` (2026-12-14): **PASS with 1 warning** — 2,788,545 rows, one per (sym, d).
  Warning `cov1: 26 % zeros on a symbol's first rows vs 1 % later` is the flag working: at the start of a chain's intraday history
  the trailing 250 bars hold no 1H mark yet, and those rows are exactly the ones left out.
- Knowability: a 4H / 1H arrow of day d = that day's regular-session bar + the PREVIOUS day's lake marks; a W / M code is stamped on
  the last trading day of a COMPLETE period; a daily arrow uses marks of bars ≤ t. `features.py` reads lake rows t … t−23 only.
- **Exposure (corrected by the review).** The arrow families were selected on 2004-12 outcomes, and WHICH sides are shown — and so
  exist in the stores and in the lake — was decided with 2013-21 and 2022-26 post-arrow returns (`tz_arrows_v2/BATCH_RULE.md`). No
  window is clean for the arrows. VERIFY is read, but **only a NULL is decisive; a pass is recorded as FORWARD_CANDIDATE**.

## Outcome-free census
| | bottom-zone bars | ordinary days |
|---|---|---|
| ↑ arrow on TZ 4H in t−2 … t | 74.0 % | 25.9 % |
| ↑ arrow on TZ 1H in t−2 … t | 50.2 % | 7.2 % |
| **U3: ↑ on 4H or 1H** (the H1 arm) | **81.4 %** | 29.3 % |
| D3: ↓ on 4H or 1H | 15.2 % | 28.1 % |
| daily ↑ arrow on t | 24.2 % | 9.3 % |
| most recent completed week = Z code | 84.7 % | 36.8 % |

An ↑ arrow on 4H / 1H is present in four bottom zones out of five: the arrow marks WHERE the price is. H1 asks whether it also
says which zone holds. In 2013-21, covered rows: arm 172,037, control (no 4H / 1H arrow) 28,778; left out: only-↓ rows 10,343
(reported), uncovered no-arrow rows 89.

## Tests (k = 2, α = 0.025 one-sided; VERIFY 2013-21 is read; a pass = FORWARD_CANDIDATE, a NULL is final)
- **First test.** VERIFY lift of the arm over the control < 1.10 → STOP, H1 NULL.
- **H1 — ↑ arrows identify.** SUPPORTED = lift ≥ 1.25, block bound > 1, ≥ 200 days, ≥ 100 tickers. WEAK = ≥ 1.125 and day bound > 1.
- **H2 — the TZ rows add to the model.** AUC(REVERSAL_ANATOMY_V1 model + 158 TZ columns) − AUC(the same model), both trained on
  2004-12 and read on 2013-21 on covered rows, with the same parameters and seed. SUPPORTED = ≥ +0.02 and block bound > 0. WEAK = ≥ +0.01 and bound > 0.
- Label, cells, residualisation, bootstrap: REVERSAL_ANATOMY_V1 (helper functions copied without a change).

## Pre-seal checklist
1. Arms counted with code (`data/meta.json`).  2. Label is close-based from t; M = Book21 entry / exit against the same-day mean.
3. Placebo on ordinary days with the same bins — built in.  4. One event set; windows purged.
5. Fresh read by an independent agent before sealing — two passes: the blocking source defect above (fixed at the source), the
   exposure correction, the most-recent-stamp fix for W / M, fail-closed store reads; second pass: no blocking defect in the fixes,
   coverage made trailing.  6. Noise rehearsal (`RA_DRY=1`) before the real run.

## Descriptive
money of the arm vs the control; ↓ only / both / ↑ only; per timeframe; the daily arrow; last week's / month's code side; ↑ on
4H / 1H with a daily ↑; placebo; TZ gain share and top features; geometry + TZ vs geometry; top decile; MINE and HOLDOUT.
