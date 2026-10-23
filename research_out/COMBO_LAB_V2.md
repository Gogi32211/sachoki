# COMBO_LAB_V2 — the Combo Lab P&L search rebuilt (2026-10-23)

Code: `backend/qlib_lab/combo_lab/search_v2.py`. Table: `combo_catalog_v2` (journal DB). Raw output:
`research_out/combo_lab_v2/h*.json`. The old `combo_catalog_pnl` is untouched and stays UNVERIFIED.

## What changed

| | old `enumerate_greedy` | v2 |
|---|---|---|
| Beam ranking and growth | OOS edge | TRAIN only (edge − 1·se, day-clustered) |
| OOS | read at every depth | read once, after the search, for every beam member |
| Bonferroni K | all tests (OOS was used to pick) | number of OOS-tested combos (166–191) |
| Rows | 9.2M (one per universe) | 5.3M ticker-days, `index` universe dropped |
| Return | fwd_h from close (close-entry) | open[t+1] + 15 bp → close[t+h], same clip |
| Baseline | global period mean | same date × ATR%-quintile mean |
| Statistics | binomial on trade win-rate | per-day means, Newey-West se (lag h) |
| Concentration | none | ≥ 30 train days / ≥ 20 OOS days; best day ≤ 25 % of summed excess |
| Russell recon day | included | excluded (last Friday of June) |
| Train/OOS boundary | labels overlapped | train ends h sessions before 2025-01-01 |
| Fresh read | — | 2026-06-05 → latest mature bar, report-only |

## Result

| h | combos explored | OOS-tested K | old `passed` | v2 passed |
|---|---|---|---|---|
| 1 | 3,783 | 191 | 208 | 2 (`best`, `load` singles, +0.02–0.03 % excess: economically zero) |
| 3 | 3,597 | 169 | 250 | 0 |
| 5 | 3,561 | 167 | 30 | 0 |
| 10 | 3,575 | 166 | 16 | 1 |
| 20 | 3,595 | 167 | — | 0 |

**The one h=10 survivor: `blue ∧ cci0r ∧ phase_D`.**
- Train: +0.26 ± 0.14 over 446 days. OOS: +0.70 ± 0.20 over 216 days, n 449. Bonferroni p 0.04.
- Fresh window: +0.16 over 57 days.
- By year: 2021 +0.07, 2022 −0.07, 2023 +0.67, 2024 +0.30, 2025 +0.75, 2026 +0.39.
- By price, 2025+: $1-5 +1.15, $5-21 −0.11, $21-89 +0.56, $89+ +0.35.
- None of its parent pairs carries the edge (`blue∧cci0r` −0.14 in 2025; `cci0r∧phase_D` negative), so it is a three-way interaction. Treat it as weak and fragile. It has not been measured on the book exit, only on a clipped close.

**The old h=10 catalog under the new rules:**
- The vol_10x combos (`clm,conso,load,vol_10x`, which the old OOS read showed at +0.99, `clm,load,vol_10x`, `clm,conso,squeeze,vol_10x`, `abs,clm,conso,squeeze,vol_10x`) have a **negative** train edge.
- `blue,cci0r,conso,fly_abcd(,v3_ge30)`: OOS +0.76..+0.79 but train +0.07..+0.16 with a best day carrying 50 %, and fresh **−0.95 / −1.15**. That is selection on OOS.
- The large singles and pairs (`blue`, `clm,load`, `clm,squeeze`) are +0.04..+0.09: real but tiny.

## Verdict

Combo Lab's "504 passed combos" were almost entirely an artefact:
- the search selected on OOS;
- the universe rows were duplicated;
- the trade-level binomial was wrong;
- the clip rewarded volatility by itself.

Rebuilt honestly, the 35 atoms give one weak h=10 combo and no h=3/5/20 combos. Keep `COMBO_LAB_TRUSTED = False`. Do not feed v2 to the journal or PreBreak v4 unless the survivor holds on the book exit.

Caveats:
- The OOS window 2025-01..2026-06 was seen by earlier Combo Lab runs. The fresh window is the clean read.
- The clip is a proxy, not a stop-first path.

## Book-exit check of the survivor — COMBO_V2_BOOK_V1 (seal 68fca3a74450e26c, k=1): **FAIL**

`blue ∧ cci0r ∧ phase_D` on the book exit (open[t+1] + 15 bp, 15 % stop, ATR×12 trail, 60 bars) against the ATR-matched control (date × band × ATR quintile).

**Headline:** n 1,051 over 575 days.
- Raw median −4.73 %; win 42 %.
- Adjusted mean **−0.68 [−2.30, +0.90]**.
- MINE +0.13; VERIFY **−1.32**.
- 2025 −1.46; 2026 **−3.94**.
- Placebo percentile vs phase_D fires: 0.16.

The catalog stores it as `book_fail`. The Brain registry has `null_combo_lab_v2`.

**Final:** Combo Lab produces no usable combo. The app's Combo Lab tab now shows the v2 catalog. The old greedy Discover endpoint returns 410.
