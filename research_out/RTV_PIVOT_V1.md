# RTV_PIVOT_V1 — RTV and pivots: the candle identifies the bottom, the confirmation costs, PP+RTV beats RTV only where RTV is a knife (2026-10-17)

**Question (user: "RTV signalebs minda daakvirde da pivotebs").** Spec sealed `9621458a72a021a0`, k = 6, VERIFY 2024-01-01..2026-07-20 read once. RTV = `combo_engine` port of the Pine (RSI2 cross-up 20 ∧ a red bar in t−1/t−2 ∧ close>open ∧ WVF spike in t/t−1); 206k fires. Pivots: Williams 3-3 `is_pivot_low_3` (known at t+3) and the ELLIOTT_MECH ZigZag (3 × ATR reversal, stamped at confirmation).

## 1. Descriptive — does an RTV bar become a pivot low? ($21+, 94,629 RTV bars)
| pivot definition | raw P(bottom) RTV vs all bars | **candle-stratified ratio** (new-10d-low × (close−low)/ATR quartile × year) |
|---|---|---|
| Williams 3-3 low | 0.208 vs 0.099 (×2.11) | **0.97** |
| ZigZag 3-ATR low | 0.093 vs 0.025 (×3.67) | **1.17** |

Inside the strata the RTV rate sits on the base rate (new-low, top candle quartile: 0.669 vs 0.623 Williams, 0.339 vs 0.291 ZigZag; off a new low RTV is *below* base). The ×2–×3.7 raw "bottom-finding" is RTV's own close>open requirement plus the new-low location — the BOTTOM_FINGERPRINT candle lesson again.

## 2. Cells (Δ = cell − matched RTV control, pp; strata date × band × ATR% quintile; book exit; day-clustered CI at α 0.05/6)
| cell | band | share of RTV | MINE Δ | **VERIFY Δ [CI]** | VERIFY years 24/25/26 | win cell / ctl |
|---|---|---|---|---|---|---|
| **A** RTV ≤3 bars after a confirmed ZigZag low | 21-89 | 4.3 % | −1.47 | **−0.19 [−1.93, +1.48]** | −0.04 / −0.10 / −0.65 | 52.0 / 62.5 |
| A | 8-21 | | −2.16 | **−1.12 [−3.50, +1.33]** | −0.48 / −1.05 / −2.50 | 44.6 / 54.7 |
| **B** RTV on a fresh 10-bar low | 21-89 | 31.1 % | +0.58 | **−0.41 [−1.35, +0.57]** | −0.70 / −0.59 / +0.34 | 45.7 / 53.7 |
| B | 8-21 | | −0.39 | **+0.09 [−1.63, +1.94]** | +1.37 / −0.29 / −1.28 | 39.2 / 47.6 |
| **C** PP+RTV (`pb_pp_rtv`, lookahead-fixed) | 21-89 | 5.4 % of all bars | −0.62 | **+0.00 [−0.88, +0.79]** | −0.03 / +0.02 / +0.02 | 50.0 / 55.0 |
| C | 8-21 | | +0.36 | **+1.19 [+0.30, +2.01]** ✓ | +0.58 / +1.38 / +1.52 | 56.9 / 48.4 |

**Population context (VERIFY, raw book-exit return):**
| | $8-21 mean / median / win | $21-89 mean / median / win |
|---|---|---|
| random-phase every-40th-bar control | +0.72 / −5.06 / 41.6 % | +1.70 / −1.10 / 46.5 % |
| RTV | +0.98 / **−8.08** / 38.9 % | +1.60 / −1.39 / 46.6 % |
| PP+RTV | +1.57 / +0.67 / 58.8 % | +1.74 / +0.02 / 50.2 % |

## Reading
1. **RTV does not identify bottoms beyond its candle** (ratio 0.97 / 1.17). Its pivot-hit rate is the new-low reversal candle's hit rate.
2. **Waiting for the pivot to confirm costs money, every year, both bands** (A: 6 of 6 year-cells negative in VERIFY, 5/6 in MINE; CIs cross zero at α/6, so a direction, not a pass). RTV after a 3-ATR rally is a strength-chase entry — the confirmation-costs law.
3. **The new-low RTV (B, 31 % of fires) is not worse than other RTV once ATR-matched** (−0.41 / +0.09): the knife is already the whole RTV population in $8-21 (median −8.08, win 39 %), not the new-low subset. The RTV|RSI35 −2.27 of RTV_V1 was the deep-oversold subset; location on a fresh low adds nothing to it.
4. **C passes its registered gate in $8-21 only** (Δ +1.19 [+0.30, +2.01], 6/6 years positive incl. MINE), and is exactly zero in $21-89. What it measures: PP+RTV (a pivot near EMA20 — a pullback in a trend) vs RTV (a capitulation bounce) — pullback vs knife, which in the lottery band is the largest gap. PP+RTV's raw $8-21 line (+1.57 / +0.67 / 58.8 %) is above the random control (+0.72 / −5.06 / 41.6 %), consistent with the ppr×NS 🟡 live-safe reading (+0.42 / median 0 vs the book control) — a better *pullback* than RTV, not a new edge; the sub-$21 band is where the price-zone law says quality is lowest, so no promotion follows.

## Verdict
1/6 by the gate (C in $8-21), interpreted as "RTV is the knife, PP+RTV is the pullback" rather than as a PP+RTV edge; A and B null with A consistently negative. **Nothing built, nothing changed:** RTV stays a display signal (RTV_V1 4/4 NULL stands), the turbo `rtv +3` removal candidate stands, ppr×NS stays 🟡. Artifacts: `rtv_pivot_v1/{spec.json, run.py, context.py, out.txt, fires.parquet}`.
