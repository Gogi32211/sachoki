# Z10T9_FWD_V1 — sealed 2026-12-02

**Question.** After the seal, does a T9 bar whose previous bar is a Z10 (same chain) beat the same-day market over the next 20 sessions?

- **Why forward-only:** ZFLOOR_COIL_V1 H4 STOPPED on its sealed first test (2004-12: +0.03 over a single inside bar, +20 % lift 0.74). The later eras looked good, but they were seen after the stop.
- **Seen, not evidence:**
  - liquid-500 M20: VERIFY +1.01 (median +0.47), HOLDOUT +1.44 (median +0.97), 19 of 23 years > 0;
  - all bars: VERIFY +0.33, HOLDOUT +0.62.
- **Event:** T9[t] ∧ Z10[t−1], codes recomputed from lake open/close with the frozen signal_engine formulas (`spec.json` definitions).
- **Outcome:** EX = r20 − same-day mean r20 of all eligible lake bars, where r20 = close[t+20] / open[t+1] − 1.
- **Tests (k = 2):**
  - H1 = all eligible bars (primary);
  - H2 = point-in-time liquid-500, expected UNDERPOWERED (~35 days a year).
- **Bar:**
  - CONFIRMED = mean ≥ +0.19 AND block bound > 0 at α AND ≥ 200 days AND ≥ 100 tickers;
  - WEAK = ≥ +0.095 AND day-cluster bound > 0;
  - else NULL;
  - fewer days or tickers than required → UNDERPOWERED.
- **Read:** verdict 2029-12-31, once; interim 2027-12-31 is descriptive only. The script refuses earlier.
- **Display meanwhile:** chart mark `T9⇡` (⚠️ საცდელი). No Brain or V4 change.
