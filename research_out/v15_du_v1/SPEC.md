# V15_DU_V1 — does 💥15m Δu = C − O say anything about the next move? · SEALED 2026-10-29

The user approved the 5-line plan ("ki") on 2026-10-29. This spec is committed before any outcome.

**Variable.**
- Δu = C − O on session t.
- O = the volume of the first 15 minutes ÷ the mean of the middle 15m blocks.
- C = the volume of the last 15 minutes ÷ the same mean.
- These are the app's 💥15m definitions; v15_build matches the app at 99.9 %.
- Source: Massive 1m (A 2003-21, B 2022-26, C survivors), regular hours ET, sessions with ≥ 3 blocks.
- Mapped to the frame by (symbol, session).

**Frame.**
- Book2 (Protocol v2) on bars_hist_2026.parquet, first 2004-01-02, last 2026-10-28.
- Entry at open t+1; A2 = excess vs the matched opportunity set.

**Windows** (purged, Book2.in_window):
- MINE 2004-01-02 … 2012-12-31;
- VERIFY 2013-01-02 … 2021-12-31;
- HOLDOUT 2022-01-03 … 2026-10-28, descriptive only.

**Shape control.**
- A shape cell is built from the day bar t:
  - close location (c−l)/(h−l), terciles;
  - gap open_t / close_{t−1} − 1, in three classes: < −0.5 %, −0.5…+0.5 %, > +0.5 %;
  - volume_t / avg_vol_20d_{t−1}, in three classes: < 0.8, 0.8–1.5, > 1.5.
- A2r = A2 − the mean A2 of the bar's shape cell. The cell means are computed over all eligible bars with Δu, separately per window.
- **A2r decides.** Raw A2 is reported.

**Cuts.** The Δu deciles, p10 and p90, are frozen on MINE eligible bars, on the variable only.

**Deciding first test (MINE only).**
- Compute the decile ladder of mean A2r.
- STOP → NULL if |D10 − D1| < 0.5 pp, or if the ladder is not monotone (|Spearman ρ(decile index, mean)| < 0.6).
- If it stops, nothing else decides. The rest is still reported descriptively.

**Hypotheses** (k = 2, two-sided, α 0.05/4 per side):
- **H1:** Δu ≥ p90 (heavy close) vs the middle (p10 < Δu < p90).
- **H2:** Δu ≤ p10 (heavy open) vs the middle.

**Verdict on MINE ∪ VERIFY.** SUPPORTED requires all of the following:
- |Δ| ≥ 0.5 pp;
- a stationary block bound (mean block 20) beyond 0 on the observed side;
- the MINE sign equals the VERIFY sign;
- ≥ 12 of 18 years with that sign;
- ≥ 200 days and ≥ 100 tickers in each arm;
- no year > 25 % of the summed yearly Δ.

WEAK = |Δ| ≥ 0.3 with the iid-day bound beyond 0. Else NULL.

**Reported.**
- Price bands, the raw A2 contrast, HOLDOUT.
- The turn (3-3 pivot) lift by Δu decile, descriptive only: pivot recognition was covered by STATE_LEVEL_FAIR_V1 V15 (O and C both in that model, 0/6).

**Consequence.** Colour or display changes for Δu are the user's decision.
