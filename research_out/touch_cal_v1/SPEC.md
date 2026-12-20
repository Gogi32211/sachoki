# TOUCH_CAL_V1 — touch odds and P(up) for the 📐 cone (sealed 2026-12-21)

**Question.** Are P(price touches +X % / −X % within 20 / 30 sessions) (X = 10 / 20 / 30 %) and P(close t+h > close t)
calibrated, and is P(up) informative beyond the unconditional base rate? Direction from shape/state is a known null
(CONE_CAL_V1 H3_STATE NULL, STRUCTURAL_KNN 0/6, REGIME_ANALOG 0/6), so H2 is expected NULL; it is tested so the app never
shows an uninformative direction number.

**Data contract.** Same frame, eligibility and guards as CONE_CAL_V1 (HBook bad-window t..t+62, Russell recon days out,
split-seam sensitivity, censoring share reported — delisting censoring biases down-touches LOW). Features use data ≤ t;
outcomes use high/low/close of t+1..t+h only.

**Engine.** T_VB: walk-forward (training rows with t+h < 1 Jan of the forecast year) empirical distribution of the
sigma-normalised path max / min per vol bucket → P(touch) for the forecast row's own threshold. T_C (VB × state) descriptive.
Direction: U_C = cell up-share vs U_BASE = unconditional up-share.

**Windows.** MINE 2005-12 · VERIFY 2013-21 · HOLDOUT 2022-26 descriptive.

**First test.** H2 STOP if ≥ 90 % of MINE h=20 rows get P(up) in [48, 52] %.

**Tests.** H1_TOUCH_CAL (VERIFY |pred − real| ≤ 2 pp per VB/h/X/side, ECE ≤ 2 pp, ≥ 14/17 years ±4 pp) → CALIBRATED /
PARTIAL / FAIL. H2_DIRECTION: Brier gain MINE & VERIFY > 0, block bound > 0 at α = 0.025, skill ≥ 0.5 %. k = 2.

**Bar.** Touch odds go on the cone badge only if CALIBRATED; P(up) only if H2 PASS.
