# RSI_FLAT_DIV_V1 — 0/3 NULL
seal 3dd1daa90fad4d04 · Book60, 2004-21 decides, HOLDOUT 2022-26 descriptive

| test | MINE | VERIFY | 2004-21 | bound | HOLDOUT | verdict |
|---|---|---|---|---|---|---|
| H1 DIV (40-bar flat base, RSI +12 and > 50): M | +0.33 | −0.07 | +0.11 (raw +0.74, median +0.58, up 52 %, n 91k) | block −0.17 · 11/18 | +0.03 | NULL |
| H2 DIV − NORSI (same base, RSI flat or falling) | −0.05 | −0.45 | **−0.27** | block −0.59 · 8/18 | −0.37 | NULL (STOP) |
| H3 DIV − BELOW (RSI rose but ≤ 50) | −0.13 | +0.14 | +0.02 | block −0.22 · 9/18 | +0.01 | NULL (STOP) |

**Notes.**
- **The divergence is not better; the quiet base is.** NORSI (flat base, RSI flat or falling) M +0.38 vs DIV +0.11. The difference is negative in both windows and in 2022-26.
- **Fama-MacBeth with 9 factors.**
  - NORSI: alone +0.28 / +0.46, with controls ≈ 0. That is the known dip / reversal mix, not the base.
  - DIV: +0.51 (t 2.4) in MINE only, −0.05 in VERIFY.
- **Plateau.** DIV 0.04-0.14 and DIV − NORSI −0.24…−0.34 in every variant (N 30/60, R 8/16, P 3/8 %). Stable, and on the wrong side.
- **Rising RSI ending > 50 vs ending ≤ 50:** ≈ 0. The "above 50" condition adds nothing.
- **AMD 2026-04-01:** Book60 raw +164 %, a top-tail case. The DIV state fires on ~120k bars.
