# XIBLI_STRAIN_V1 — sealed 2026-11-11 (Protocol v3, k = 2)

Physics: strain energy U = ∫ M²/2EI — the beam is the 60-day price path, the neutral axis its OLS log-price line, the bending its
residuals, the stiffness EI the window's daily σ. Low U = smooth path ("frog in the pan", Da-Gurun-Warachka 2014), high U = jumpy.

- Every 5th trading date, all eligible stocks; winners = top 30 % ret60 of the date, losers = bottom 30 %; U tercile within the group.
- **H1** winners: low-U − high-U ≥ +0.19 (Book60 market excess), same cell (year × band × ATR q × ret60 quintile).
- **H2** losers: low-U − high-U ≤ −0.19 (smooth declines keep falling).
- First tests: |ρ(U60, ret60)| 0.008 < 0.8 (passed, feature-only); H1 MINE Δ < +0.19 / H2 MINE Δ > −0.19 → STOP.
- 60 = Book60 / MOM60 horizon, fixed in advance; 20 and 120 bars descriptive only (plateau check).
- Windows MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (sign required). α 0.025. Nothing changes in the Brain.
