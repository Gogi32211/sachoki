# RESID_MOM_V1 — sealed 2026-11-11 (Protocol v3, k = 3)

Residual momentum (Blitz, Huij & Martens 2011): the stock's own drift after removing SPY and its sector ETF.
- RM12 = t-stat of the idiosyncratic drift of a no-intercept OLS (r on SPY, sector ETF) over 230 daily returns ending 21 bars before t
  (12-1, the literature standard; the user asked why 60 — formation is now 12-1, outcome stays Book60). Every 5th date.
- **H1** top RM12 quintile vs same-day market ≥ +0.19 (Book60).
- **H2** inside the same RAW 12-1 momentum quintile: top − bottom RM12 tercile ≥ +0.19 (residual adds to plain momentum?).
- **H3** inside RS-intact names: top − bottom RM12 tercile ≥ +0.19 (a ranking inside 🏆RS).
- Redundancy ρ(RM12, raw12) 0.844 < 0.9 (passed). First tests MINE < +0.19 → STOP. Windows MINE / VERIFY / HOLDOUT (all signs). α 0.0167.
- Descriptive: RM6 (6-1), RM3 (3-1) plateau; 120 / 250-bar holds; plain raw momentum.
