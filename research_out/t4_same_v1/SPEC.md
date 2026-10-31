# T4_SAME_V1 — Z*→T4 through the T6 lens (RSI × CCI, deep oversold, first 1H bar, SPY-RS) · SEALED 2026-10-31

User 2026-10-31: "igive rakursit T4 gavaanalizot" → descriptive census by previous code (shown) → 4-hypothesis plan → "ki, daamtkice da daiwye". Committed before any outcome. T4 = bull bar engulfing a bear bar (signal_engine cT4), so the previous bar is a Z code.

**Frame.** Protocol v2.1 Book21 2004-01-02..2026-10-28, trail_v2, entry open t+1 + 15 bp, A2 = excess vs date × price band × ATR quintile.
Codes, RSI (frame rsi_14), CCI (app CCI(20) per chain), SPY-RS (close/SPY > EWM200, min 120), 1H first bar — exactly as in T6_RSICCI_V1 (900e150) and T6_H1RS_V1 (1aed2fb).
**E** = Book21-eligible bar with code T4 and previous code Z*. U = eligible bars with a code (and finite RSI/CCI where used).
Windows: 20 y MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive, once). 1H: MINE 2021-07-02..2023-12-29 · VERIFY 2024-01-02..2026-10-28.

**Hypotheses** (k = 4, α = 0.05/4; each has its own first test on MINE — failing it = NULL for that H):
- **H1 grid** (booster). RSI < 40 / 40-50 / 50-60 / 60-70 / ≥ 70 × CCI < −100 / −100..0 / 0..100 / ≥ 100. First test: spread of MINE A2 over cells with n ≥ 300 ≥ 0.5. Cell* = best MINE A2 (n ≥ 300). Verdict on VERIFY only: mean ≥ 0.5 · block bound > 0 · ≥ 6/9 years > 0 · max year share ≤ 0.25 · ≥ 100 days · ≥ 100 tickers · A2[E & cell*] − A2[U & cell*] > 0.
- **H2 deep oversold** (booster). E & RSI < 40 & CCI < −100 (named before looking at T4). First test: MINE A2 ≥ 0.3. Verdict: verdict_v2 on MINE ∪ VERIFY, MINE and VERIFY > 0, and A2[E & cell] − A2[U & cell] > 0 on MINE ∪ VERIFY.
- **H3 first 1H bar = T4** (VETO side, −1, from the T6 result). Δ = A2[E & first-1H T4] − A2[E & first-1H ≠ T4]. First test: MINE Δ ≤ −0.3. SUPPORTED: Δ ≤ −0.5 · upper block bound < 0 · MINE and VERIFY Δ < 0 · ≥ 4/6 years < 0 · year share ≤ 0.25 · ≥ 100 days and tickers per arm.
- **H4 SPY-RS** (booster). Δ = A2[E & RS] − A2[E & ¬RS]. First test: MINE Δ ≥ 0.3. SUPPORTED: Δ ≥ 0.5 · block bound > 0 · MINE and VERIFY > 0 · ≥ 12/18 years · share ≤ 0.25 · ≥ 200 days · and A2[E & RS] − A2[U & RS] > 0 (MV).
WEAK = side·mean ≥ 0.3 with the day bound on the right side. Else NULL.

**Descriptive.** full grid per window · worst cell · price bands $5-21 / $21-89 / ≥ $89 · yearly · previous-code split for H2.
**Consequence:** none automatic.
