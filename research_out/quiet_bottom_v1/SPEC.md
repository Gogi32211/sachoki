# QUIET_BOTTOM_V1 — sealed 2026-12-02

**Question.** After a deep fall, do 4 quiet days in a row on stuck closes at the bottom (H1) beat the market over 20 days? Does the first volume thrust out of such a base (H2)? And do they beat the same deep-fall days or thrusts without a quiet base? The idea came from the user's USAR chart.

- **Deep fall:** close ≤ 70 % of the 60-day max AND in the bottom 10 % of the 60-day close range.
- **Quiet day:** rvol ≤ 0.9. Half-days are skipped.
- **Tight:** the streak's closes lie within 1 ATR.
- **H1:** the day the quiet tight streak first reaches 4.
- **H2:** within 10 days after a base, the first T-code day with rvol ≥ 1.2 that closes above the base.
- **Controls:**
  - C1: deep-fall days without a quiet streak;
  - C2: the same thrust without a quiet base.
  - Matched by year × ATR quintile × price band.
- **Universe:** eligible lake rows with close ≥ $3.
- **First test (MINE 2004-12, final):** STOP if Δ vs control < +0.19.
- **Bar (k = 2, α 0.025):**
  - SUPPORTED = M20 ≥ +0.19 AND block bound > 0 AND VERIFY > 0 AND ≥ 200 days AND ≥ 100 tickers;
  - WEAK = M20 ≥ +0.095 AND day bound > 0.
- **Descriptive:** streak dose 1-5, price bands, eras, years, HOLDOUT, 🧊 Coil-Floor overlap.
