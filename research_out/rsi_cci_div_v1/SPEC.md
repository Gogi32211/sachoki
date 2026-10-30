# RSI_CCI_DIV_V1 — RSI ↔ CCI agreement at LL / HH pivots · SEALED 2026-10-30

User 2026-10-30, with a Superchart screenshot (RSI flat at 66-69 while CCI goes 148 → 110): "amat divergencias an korelacias tu vakvirdebit LL HH ze?". Plan approved: "ki, daamtkice da daiwye". Committed before any outcome.

Prior, stated before running:
- RSI-14 and CCI-20 are correlated 0.83 in level and 0.78 in daily change (2004-21 liquid).
- The 📐 price-vs-RSI divergence × RS was +4.14 on 2021-26 but only +0.20 (12/18 years) on the 20-year retest (edge_hist_v1).
- Requiring both oscillators added nothing in 2021-26.

**Data.**
- Stitched DB: hist ≤ 2021 + production ≥ 2022, universe ≠ index. One row per (ticker, date).
- Fields: OHLC, rsi_14, cci_20, swing_type_3.
- Pivots: swing_type_3 ∈ {LL, HL} (low side) or {HH, LH} (high side).

**Divergence**, comparing a pivot to the previous pivot of the same side, same ticker:
- LL: osc is higher than at the previous low pivot.
- HH: osc is lower than at the previous high pivot.

| arm | RSI diverges | CCI diverges |
|---|---|---|
| CCI_ONLY | no | yes |
| RSI_ONLY | yes | no |
| BOTH | yes | yes |
| NONE (control) | no | no |

**Causality.** A 3-3 pivot at row i is known at the close of row i+3 (the third later DB row of the same ticker).
- The event bar is i+3, and Book2 enters at the open of the following bar.
- The event bar is joined to the Book2 frame (bars_hist_2026) on (ticker, date) with the shape check of T11_RSI6080_V1 (c/o and h/l within 1e-3).
- Only Book2-eligible bars are used.

**Frame.** Book2 trail_v2, A2 = excess vs the matched set (date × price band × ATR quintile).
Windows (purged in_window): MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive only).

**Deciding first test (MINE).** If none of the six contrasts reaches 0.5 pp in its claimed direction → STOP, and all are NULL.
- LL arm − LL NONE ≥ +0.5.
- HH arm − HH NONE ≤ −0.5.

**Hypotheses** (k = 6, one-sided, α = 0.05/6). Each arm vs its side's NONE:
- LL CCI_ONLY / RSI_ONLY / BOTH: claimed > 0 (buy booster).
- HH CCI_ONLY / RSI_ONLY / BOTH: claimed < 0 (do-not-buy / exit).

The verdict is on MINE ∪ VERIFY. SUPPORTED requires all of:
- passing the first test;
- |Δ| ≥ 0.5 in the claimed direction;
- the contrast block bootstrap bound (mean block 20) beyond 0;
- MINE and VERIFY Δ both on the claimed side;
- ≥ 12/18 years on the claimed side;
- max year share ≤ 0.25;
- ≥ 200 days and ≥ 100 tickers per arm.

WEAK = |Δ| ≥ 0.3 claimed side with the iid-day bound beyond 0. Else NULL.

**Reported, descriptive only.**
- Arm shares.
- RSI zone at the pivot (< 30 / 30-50 / 50-70 / ≥ 70).
- Divergence size (CCI difference terciles for CCI_ONLY).
- Price bands; HOLDOUT; A2 of each arm vs 0.
- Overlap with the naked 📐 definition (low pivot is LL, RSI higher, RSI at pivot < 45).

**What would change my mind:** if CCI_ONLY ≈ BOTH ≈ 0, RSI/CCI disagreement carries no information.

**Consequence:** none automatic; any wiring is the user's decision.
