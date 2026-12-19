# TZZT_LGBM_V1 (sealed 2026-12-19, Protocol v3, k = 2)

Can LightGBM over all 20-year lake signals (2,995 cols) + the four TZ codes, trained on 2004-12 TZZT bars only, pick the TZZT bars that beat other T bars in 2013-21?

- Outcome x = Book R2 − same day × band × ATR cell mean of non-TZZT T bars (liquid-500); label x > 0.
- Per day, TOP = model-score percentile > 0.8 among that day's TZZT (days ≥ 5 events).
- **H1** VERIFY TOP mean x (verdict_v3). **H2** VERIFY TOP minus the same day's other TZZT. First test: H1 < +0.19 → STOP.
- Bar: SUPPORTED (≥ +0.19, block bound > 0, α 0.025) and ≥ 6/9 years; then a causality read of the top features. HOLDOUT 2022-26 descriptive.
- Prior NULL: REVERSAL_ANATOMY 0/3, BOTTOM_EVIDENCE LGBM +0.017 AUC, UP_COMBO 0/10, EDGE_BOOSTER 0/1.

## Data contract
173,699 events (MINE 69,696), lake match 100 % at t…t−3, features read no outcome (features.py). Event frame = TZZT_RECLAIM_V1 CONTRACT PASS.

## Pre-seal review (applied before sealing)
- 91 Edge-family columns (selected on 2021-26 results) excluded from the model.
- Causality read of the top-20 features is mandatory for WEAK and SUPPORTED; pivot-run atoms (ANAT, TURN·58, TOP·58, ⟲ROW) flagged if in the top-25.
- Volatility-beta check: TOP ATR% vs its cell controls and TOP x re-matched on same-day ATR deciles (descriptive).
