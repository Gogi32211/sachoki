# COMPARE_V4_V5_LS_V1 — V4 vs V5 vs 🧩LS

Sealed 2026-10-23, seal `7ec088c0807dce63`. Descriptive only: k = 0, no verdict, no build. Code and output are in `research_out/compare_v4_v5_ls_v1/`: `run.py` + `out.txt` for the comparison, `diag.py` + `diag_out.txt` for the diagnostic.

**Outcome measure.** Liquid $8+ bars. Each bar's book-exit return minus the matched control (date × price band × ATR quintile). "Spread" = top 20 % minus bottom 20 %, ranked per date, pooled.

## Full history 2021-10 .. 2026-07-20 (V4, V5)

| score | spread Q5−Q1 | daily IC | $8-21 / $21-89 / $89+ |
|---|---|---|---|
| V4 | **+0.99** [+0.75, +1.21] | +0.016 | +1.91 / +0.92 / +0.50 |
| V5 | −0.10 [−0.31, +0.13] | −0.002 | ≈ 0 everywhere |

- **V4 is monotone across quintiles** (−0.56 → +0.43) but unstable by year:

  | year | 2021 | 2022 | 2023 | 2024 | 2025 | 2026 |
  |---|---:|---:|---:|---:|---:|---:|
  | V4 spread | −1.11 | +0.13 | +0.82 | +1.18 | +2.48 | +0.56 |

- **V5 ranks nothing.** Its + / 0 / − groups are all ≈ 0, which repeats TC_CONVERGENCE_V1.
- **V4 and V5 partly agree:** median daily ρ +0.36, top-20 % overlap 0.37 (random overlap is 0.20).

## The clean LS window 2026-04-23 .. 07-20

This is the only stretch where LS is out-of-sample with a complete horizon: 60 sessions, 152k bars.

| score | spread Q5−Q1 | daily IC |
|---|---|---|
| V4 | −2.84 [−4.08, −1.68] | −0.032 |
| V5 | +0.18 [−1.00, +1.40] | +0.005 |
| **LS** | **−3.16 [−4.57, −1.82]** | **−0.100** |

- **LS by quintile:** +0.75 / +1.37 / +0.32 / −0.45 / **−2.41**. The top quintile was the worst. Within LS top-20 %, V4 and V5 do not rescue it.
- **Agreement:** V4 ~ LS ρ +0.20, V5 ~ LS −0.04.

## Diagnostic: is it the window or the model?

Spread by window. A "research-style" model is trained on MINE only (2021-10..2023-12).

| window | MINE model full | MINE baseline | production LS | production baseline |
|---|---:|---:|---:|---:|
| 2024 | +1.66 | +0.37 | +5.68 (in-sample) | +2.73 (in-sample) |
| 2025 | +2.84 | +1.35 | +9.67 (in-sample) | +5.22 (in-sample) |
| 2026-01..04-22 | −1.13 | −0.76 | +7.96 (in-sample) | +3.42 (in-sample) |
| **W_LS 04-23..07-20** | **+3.11** | **+3.53** | **−2.92** | **+1.50** |

Production LS by month in W_LS: Apr −1.96 · May −2.69 · Jun −4.12 · Jul −1.79. The MINE model in May / June: +4.34 / +4.51.

## What it says

1. **The production 🧩LS model is regime-overfit.**
   - It was trained on labels through 2026-07-20, so its training data includes Jan–Apr 2026. In-sample its spread reaches +8..+10, against an honest +1.7..+2.8.
   - Out of sample it **inverted** (−2.9) in every month. The MINE-only model with the same features was positive in the same window.
   - Bars of one date share an outcome regime, so 1.2 M training rows are really ~1,100 date-clusters. LightGBM learned which stocks won in early 2026, and that pattern reversed in May–June.
2. **In W_LS, even the honest model added nothing over its baseline** (+3.11 vs +3.53). The window was driven by ATR/price, not by the layers.
3. **V4** is a weak, unstable positive ranker over history (+1 pp), and it also inverted in this window.
4. **V5** has no ranking information.

## Consequence

- **The forward test stays as sealed** (LAYER_SCORE_FWD_V1, read ≥ 2027-04-01). These 60 days lie before its window and were not part of it; nothing is re-tuned.
- **What to do with the 🧩LS display** (Ultra column + Superchart row) is the user's decision.
- **Lesson.** A cross-sectional model trained on recent data with date-clustered labels needs:
  - an embargo / old-only training window, and
  - an OOS check before it is displayed.

  In-sample spreads are meaningless here.
