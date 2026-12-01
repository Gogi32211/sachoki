# RSI_EMA_CROSS_V2 — sealed 2026-12-01 (2nd trial of the family)

V1 (EMA14/EMA34 of RSI, seal 331efa2943d7b2a7) = 0/3 NULL. User chose RSI-based **EMA34 (yellow) / EMA89 (fuchsia)**.
Same three hypotheses, same cell-matched base (RSI 5-pt bin × band × ATR q), liquid-500 primary, same windows and bar:
- H1 (+): RSI crosses above E34, E89 ≥ 50, RSI below E89 within the last 5 bars.
- H2 (+): RSI first bar above both E34 and E89 after RSI < 40 within 5 bars.
- H3 (− veto): RSI crosses below E34 from ≥ 70.
Warm-up chain position ≥ 200. **α = 0.05/6** (family: 2 trials × k 3). First test: MINE matched delta H1/H2 < +0.19, H3 > −0.19 → STOP.
