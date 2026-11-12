# RSI_COIL_MTF_HOLD_V1 — sealed 2026-11-12 (k = 1, α = 0.05)

**Question.** This is a single HOLDOUT read on 2022-26, a period no study has looked at for this split. Do 1D RSI-coil signals whose 1D retest days had a **1H RSI washout (min < 25)** beat the other signals on Book60?

**Data.**
- 1H RSI is built from the Massive 1m B store. It was validated against the hist 1H store: corr 1.0, |diff| 0.025.
- Covered: 62,303 / 72,273 signals. The uncovered ones are delisted names, so this is a survivor universe; both arms sit inside it.
- F6 share is 32.7 %. No outcome was looked at.

**Bar.**
- SUPPORTED = Δ ≥ +0.19, block bound > 0, ≥ 200 days and ≥ 100 tickers in the F6 arm.
- WEAK = Δ ≥ +0.095 with an iid-day bound > 0.
- Else NULL.

**Power.** MDE ≈ 0.5 against an in-sample effect of +0.30. A NULL is weak evidence; a pass is strong.
