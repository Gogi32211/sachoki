# LOWVOL_BARS_V1 — sealed 2026-12-02

**Question.** Does a very-low-volume bar precede a bigger move (a breakout) than the same code on normal volume, and in which direction? Two families are tested:
- **INSIDE bar:** Z9, T10, Z10, T9;
- **ODD bar:** T11, T12, T5, Z5, Z11, Z12.

The idea comes from the user's XAUUSD 1m chart: an inside bar on very small volume is "the breath before the breakout".

- **Low volume:** rvol ≤ 0.5, where rvol = volume ÷ the mean of the previous 20 bars (on 1H: the same bin over the previous 20 days). Plateau checks at 0.3 and 0.7.
- **Control:** the same codes on normal volume (0.8-1.25), in the same cell of year × ATR quintile × price band × code.
- **Tests (k = 6, α 0.0083):**
  - **Size:** the range of the next 10 1D bars ÷ ATR, or of the next 20 1H bars ÷ 1H ATR.
  - **Direction:** h20 vs the market (M20) on the side MINE chooses.
  - **Per family:** size on 1D, direction on 1D, size on 1H.
- **First test (MINE 2004-12, final):**
  - size: STOP if lift < 1.10;
  - direction: STOP if |M20| < 0.19 and |Δ vs control| < 0.19.
- **Bar:**
  - size: SUPPORTED needs lift ≥ 1.20 plus block bound, VERIFY > 1, ≥ 200 days and ≥ 100 tickers;
  - direction: SUPPORTED needs M20 ≥ +0.19 on the side plus bound, and VERIFY on the side;
  - WEAK at half the threshold.
- **Prior art:** ⚡CHARGED found pre-spike days LOUDER and low volume subtracting. Volatility clustering predicts SMALLER moves after quiet bars. HOLDOUT 2022-26 is reported, not required.
