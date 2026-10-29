# STATE_LEVEL_FAIR_V1 — does 1H still add to the daily state once the daily LEVEL is in the baseline? (sealed 2026-10-29, before any outcome)

User request 2026-10-29 ("ki, gaushvi es samartliani testi") after the external STATE_RESEARCH_SUMMARY (ChatGPT folder, data only):
1H→1D added ΔAUC +0.04/+0.05 for EQ_LOW / EQ_HIGH and +0.005…+0.013 for strict classes over a daily baseline of 32 m3…p0
candle fields. Those fields carry no information on where today's low / high sits relative to the previous pivot, although that
is fully known at the close from 1D alone. Pre-check (800 random tickers, 2017-26): a close-known "left-min and equal to a prior
low" flag has recall 100 % and AUC 0.99 for EQ_LOW; for strict LL / HL the level flag lifts AUC 0.85 → 0.95.

## Data (read-only, unchanged)
Exactly the external common cohort: /Users/sachoki/Documents/ChatGPT/Goga/hourly_daily_common_link/{fit,test1,test2}.parquet
(fit 597,578 · test1 2017-21 365,786 · test2 2022-26 452,054 days), its targets (low/high: 1 strict extreme, 2 HL/LH, 3 EQ, 4 first),
its features (D = 32 daily fields, S2 = 4 hourly S1 + 6 hourly fields, common = weekday, nbars, lo/hi_s_available).
Nothing is written into that folder.

## New daily LEVEL features (1D only, known at the close of day t; hist ≤ 2021 + prod ≥ 2022, same dedup as the atlas build)
ref_lo = low of the last pivot low CONFIRMED by t (index ≤ t−3); left3 = min(low[t−3..t−1]).
lvl_lo: 0 low_t > left3 (cannot be a pivot) · 4 low_t == left3 (adjacent tie) · otherwise vs ref_lo: 1 below · 2 equal · 3 above · 5 no ref.
dist_lo = low_t / ref_lo − 1. Mirror for highs (lvl_hi with 1 above / 3 below, dist_hi = high_t / ref_hi − 1).
Label check (validation only, uses future bars): pivot labels recomputed from the same bars must agree with the cohort's
low/high labels on ≥ 99.5 % of rows, and the cohort's lo_d_low / hi_d_high must equal our bars; else STOP.

## Models (identical to the external study): HGB max_iter 150, 31 leaves, min_leaf 30, L2 1, lr 0.1, no early stopping,
seed 314159, categorical = all non-probability columns; fit on fit, predict test1 / test2.
Per target, 4 fits: D, D+S2, DL (= D + level), DL+S2.
Reproduction check: D+S2 − D must reproduce the external ΔAUC within 0.002 (else report, do not reinterpret).

## Primary contrast (6 targets: strict LL, HL, EQ_LOW, strict HH, LH, EQ_HIGH)
ΔAUC_fair = AUC(DL+S2) − AUC(DL), per era; 95 % CI = the external helper (300 paired 8-week block bootstrap).
Bar (unchanged external rule): ΔAUC_fair ≥ +0.01 in both eras AND positive in ≥ 80 % of test years → the 1H candidate survives.
Also reported: AUC(DL) − AUC(D) (what the level alone adds) and share of the original 1H gain that remains.
k = 6. Descriptive recognition only; no trading claim; V1 unchanged; research is not a Brain veto.
Prediction stated now: EQ_LOW / EQ_HIGH 1H gain collapses below +0.01; strict classes shrink.
