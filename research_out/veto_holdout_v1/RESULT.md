# VETO_HOLDOUT_V1 — 1/5 SUPPORTED, 2 WEAK, 2 STOP (seal b35dbed7bba2c6d3, one HOLDOUT read 2026-11-05)

HOLDOUT 2023-01-03 → 2026-10-16 (last matured fire), never read by the L4 miners or the gate. Unit: Book60 A day-mean (pp).

| H | veto | HOLDOUT A | block upper (α .01) | years − | J0 | bands − | interaction | idio | verdict |
|---|---|---|---|---|---|---|---|---|---|
| H1 | G3→G3 (prod G3²) | **+0.93** | — | 1/4 | +0.77 | 0/3 | — | +0.87 | STOP (reversed) |
| H2 | PHYS:S2D ∧ ret20 q5 | **−1.83** | −0.66 | 3/4 | −0.66 | 3/3 | −1.64 | −1.07 | **SUPPORTED** |
| H3 | wyc MKDN ∧ ret20 q5 | −0.94 | −0.11 | 3/4 | −0.29 | 3/3 | +0.00 | −0.39 | WEAK |
| H4 | gap G3-N | **+0.72** | — | 0/4 | +0.80 | 0/3 | — | +0.50 | STOP (reversed) |
| H5 | DIST-TR ∧ ATR q1 | −3.30 | −0.51 | 4/4 | −3.66 | 1/3 | +1.07 | −4.15 | WEAK |

## Robustness (descriptive, sealed before the read)
- **H2 is a plateau with a dose response.** ret20 q4 −0.74, q4-5 −1.13, q5 −1.83; S2D alone −0.20. Horizons h5 −0.54 → h10 −1.01 →
  h20 −1.57 → Book60 −1.83 (monotone). Every year 2004-2025 is negative (22/22; 2026 partial +0.04). Median −6.0, win 35.7 %.
- **H3: the context adds nothing** (interaction 0.00). MKDN alone is already −0.67, and every year 2004-2025 is negative (22/22).
  So it is a MKDN-state veto, not a combination.
- **H5 is a lottery.** 131 tickers, median +0.49 and win 55.8 % against a mean of −3.30 (2022 −11.5, 2024 −8.3). Only the $21-89 band
  is negative. DIST-TR alone −2.77. It is tail-driven, so it is not usable as a rule.
- **H1 / H4: the G3 gap family flipped.** It was negative 2008-2021 (the discovery saw that era) and positive 2022-26 (2025 +3.4 / +2.0).
  This is the same flip as the memory's G3 gap-chain family (positive 2021-26). The family is time-varying, not a veto.

## Causality audit (code read; subagent report)
None of the five signals uses data after bar t.
- **PHYS:S2D** = two of three EMA pairs bearish (9<20, 20<50, 50<200). Same `bar_physics` code in both eras, but prod is recomputed
  nightly over the stored history, so it is revisable.
- **wyc_phase** is a forward-only state machine (EMA50/200, ATR < 0.7·EMA50(ATR)). Hist and prod are inconsistent: prod is stamped once
  at append with short warm-up before 2026-10-09, and in prod since 2025 it disagrees with phys_wyc on about 58k rows.
- **G3-N** uses the same-bar ATR, which is end-of-day causal.
- **G3→G3** uses `shift(+1)` only. Its hist / prod universes differ.

## Reading
- **H2 = an independent rediscovery of the known sub-200 rally suppressor** (state B: bear-market rally). A stock in a downtrend
  (EMAs bearish) that has just rallied into its top 20-day quintile fades: −1.8 pp vs the same-day cell, every year for 22 years,
  in every band, factor-free −1.07, in the HOLDOUT too.
- **Brain impact (descriptive).** H2 hits 0.67 % of Brain candidate fires (A +0.15 vs +0.35 for the rest), H3 3.9 % (+0.12 vs +0.36).
  Applying all five blindly would hit 15.7 % of candidates whose A is HIGHER (+0.83 vs +0.27), driven by the G3 codes. Do not apply
  H1 / H4.
- No live rule changes without the user's ✅.
