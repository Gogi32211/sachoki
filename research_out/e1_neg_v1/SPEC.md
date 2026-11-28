# E1_NEG_V1 — sealed 2026-11-29 (k = 2, α = 0.025, side −)

**Event.** E1NEG = earnings reaction ≤ −2.95 ATR vs SPY, the mirror of E1.

**Tests.**
- **H1:** buy at the next open with the Book exit — does it lag the market?
- **H2 (veto):** do Edge fires within 60 sessions after an E1NEG event lag same-day Edge fires without one?

**Windows.** MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive).

**Rule.**
- **STOP** if the MINE lag < 0.19.
- **SUPPORTED** needs all of:
  - pooled lag ≥ 0.19;
  - block bound < 0;
  - VERIFY < 0;
  - ≥ 200 days and ≥ 100 tickers.

**Never measured before.** Large negative reactions.
