# CONF20_V1 — a new 20-feature CONF built on independent history · SEALED 2026-10-30

User 2026-10-30, after CONF_HIST_V1 = 0/3 (the old CONF is a 2021-26 in-sample artefact): "modi damoukideblad aawyve axali CONF 20 indikatori romelic 20 welzea optimirebuli". The user asked for it to be done independently, so the design is pre-registered here and committed before any fit or outcome.

**The lesson built in.** Choosing from many candidates on the same years the score is judged on creates an artefact. So the score is trained on one era and judged on another it has never seen.

**Data.**
- Candidate features: the 217 CONF feature definitions (conf_score.build_features, unchanged), computed on the stitched 1D DB (hist ≤ 2021, prod ≥ 2022) exactly as in CONF_HIST_V1/build.py.
- Target y = Book2 A2 of bar t (next-open trail_v2 excess vs date × price band × ATR quintile). Bars are joined to bars_hist_2026 with the shape check and must be eligible.
- Eras (purged in_window):
  - TRAIN = 2004-01-02..2012-12-31, the only data used for selection and weights;
  - TEST = 2013-01-02..2021-12-31, decides;
  - HOLDOUT = 2022-01-03..2026-10-28, descriptive (the old CONF's selection era).

**Model (TRAIN only).**
1. Training rows: a 30 % random sample of the eligible TRAIN rows (seed 20261030). y is winsorised at its TRAIN 1st / 99th percentiles. Features with TRAIN prevalence < 0.2 % are dropped.
2. Stability selection: for each of the 9 leave-one-year-out folds of TRAIN, fit an L1 linear regression (sklearn Lasso on 0/1 features, fit_intercept) with alpha set so that 30 ± 5 features are non-zero, by bisection on alpha.
3. Keep features non-zero in ≥ 7 of 9 folds, rank them by mean |coef|, and take the top 20 (fewer if fewer qualify).
4. Weights: OLS on the full TRAIN sample using those features only. CONF20 = Σ β_f · feature_f; the intercept is dropped.
5. Placebo (selection-noise yardstick): repeat steps 1-4 five times with y permuted within each date, and score TEST with each placebo model.

**Scoring.** CONF20 is computed for every eligible bar 2004-26. Cut points come from the TRAIN score distribution: top decile (≥ p90) and bottom decile (≤ p10).

**Deciding first test (TRAIN, in-sample).** If mean A2 of the top decile − the bottom decile < 1.0 pp → STOP. A score that cannot separate even the data it was fit on has nothing to test.

**Hypotheses** (k = 3, judged on TEST only, α = 0.05/3):
- **H1 ranking.** The daily cross-sectional Spearman IC(CONF20, A2), averaged over TEST days. PASS requires all of:
  - mean > 0;
  - stationary block bootstrap bound over days (mean block 20) > 0;
  - ≥ 6/9 TEST years with a positive mean IC;
  - TEST mean IC > the max of the 5 placebo models' TEST mean IC.
- **H2 booster.** Top decile − all TEST bars ≥ +0.5 pp, with a contrast block bootstrap bound > 0 and ≥ 6/9 years > 0.
- **H3 veto.** Bottom decile − all TEST bars ≤ −0.5 pp, with bound < 0 and ≥ 6/9 years < 0.

**Reported, descriptive only.**
- The chosen features with β and their TRAIN prevalence.
- The decile ladder per era.
- HOLDOUT IC and tails.
- Price bands.
- Comparison with the old CONF on the same bars.
- The final production weights refit on TRAIN + TEST, used only if H1 passes and as the user decides.

**Consequence:** nothing is wired into the app automatically. A PASS gives a candidate row or column for the user to decide on.
