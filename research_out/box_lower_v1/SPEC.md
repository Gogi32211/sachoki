# BOX_LOWER_V1 — sealed 2026-11-08 (seen data → best label FORWARD_CANDIDATE)

**Question.** Does buying the lower third of a wide high base add anything beyond an ordinary pullback in an uptrend and beyond the Edge book?

The group mean was already seen in WIDE_BOX_VOL_V1, so only the unseen contrasts are tested here.

**Definitions (L = 40; 30 / 50 descriptive).**
- **Context:** close above EMA50 on ≥ 90 % of the last 40 bars, and EMA50 rising.
- **Wide base:** the 40-bar range is 15-35 %.
- **LOWER:** the first close in the lower third of a wide base.
- **CONTROL:** the first close in the lower third of a non-wide context (range < 15 % or > 35 %).
- Both use a 20-bar cooldown.

**Tests (k = 3, α = 0.0167).**
- **H1:** LOWER − same-month CONTROL > 0.
- **H2:** daily Fama-MacBeth on all context rows, A ~ LOWER + ret60 / RSI / dd60 / band / ATR, b > 0.
- **H3:** LOWER events with no Edge fire in t−5..t, A > 0.

**First test.** If H1 MINE < +0.25, STOP all three.

**Bar.**
- **FORWARD_CANDIDATE:**
  - H1 / H3: verdict_v2 (≥ +0.5, block bound > 0, ≥ 12/18 years, ≥ 200 days, ≥ 100 tickers) AND all three windows > 0.
  - H2: b ≥ +0.5, t ≥ 2.13, all windows > 0.
- **WEAK:** ≥ +0.3.
- A FORWARD_CANDIDATE gets its own sealed forward read. Nothing is built before.
