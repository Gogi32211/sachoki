# WIDE_BOX_VOL_V1 — sealed 2026-11-08

**Question.** Inside a wide high base, does the volume signature improve an entry vs the same kind of box without it?
- Signature = up-day volume ≥ 1.4 × down-day volume AND the daily volume-profile POC in the upper half.
- Origin: the RGTI 2025 box anatomy.

**Box (t, L = 40; 30 / 50 for plateau).** All three conditions over the last L bars:
- range 15-35 %;
- close above EMA50 on ≥ 90 % of the bars;
- EMA50 rising over the window.

**Entries** (next open, 20-bar cooldown per ticker):
- **LOWER:** the first close in the lower third of the box (signature as of t).
- **BREAKOUT:** the first close above the box high of t−1 (signature as of t−1).

**Measure.** X = A2(SIG event) − the mean A2 of NOSIG events of the same type in the same month.

**Tests (k = 2, α = 0.025).**
- H1: LOWER X > 0.
- H2: BREAKOUT X > 0.

**First test.** STOP if MINE X < +0.25, or if SIG covers > 70 % of the events. Pre-seal coverage: LOWER 9.3 %, BREAKOUT 37.2 %.

**Bar.**
- **SUPPORTED:** verdict_v2 (≥ +0.5, block bound > 0, ≥ 12/18 years, year share ≤ 0.25, ≥ 200 days, ≥ 100 tickers) AND MINE > 0 AND VERIFY > 0.
- **WEAK:** ≥ +0.3 and day bound > 0.

HOLDOUT 2022-26 is descriptive, because the idea comes from RGTI 2025.

**Descriptive.**
- Raw A2 per entry type.
- Components: udv only, POC only, both.
- Signature age; volume dry-up.
- L = 30 / 50 plateau.
- Years, SPY regime, price bands.
- Fama-MacBeth on monthly cross-sections; power / MDE.
