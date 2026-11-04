# VARIANT_SWITCH_V1 — 0/2 NULL (narrowly) (seal 08f09c867ecd7088)

Walk-forward, 10 frozen families, 1,978 family-months 2005-21 (choice scored on months m-15..m-4, matured outcomes only).

| rule | MINE | VERIFY | pooled | month-block lower bound | + years | random-variant placebo (p5 / p50 / p95) | p | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 always the trailing-best variant (vs parent, every family-month) | +0.32 | +0.25 | **+0.28** | +0.012 | 13/17 | −0.03 / +0.10 / +0.24 | 0.015 | NULL (bar +0.5; WEAK needs +0.3) |
| H2 switch only when the parent's trailing record < 0 (switched months, 51 %) | +0.37 | +0.20 | **+0.26** | −0.035 | 11/17 | −0.13 / +0.04 / +0.21 | 0.014 | NULL |

- Real but small: switching beats the fixed parent by about +0.28 pp per trade, beats a random variant (p ≈ 0.015), is positive
  in 13 of 17 years, but stays under the sealed +0.5 / +0.3 bars. Year-to-year gain does not persist (same sign next year 0.50).
- Much of the gain is "the parent is the weakest variant": a random eligible variant already beats the parent by +0.10 and
  the equal-weight of all variants by +0.10. The hindsight ceiling is the 🕐DR / 🏆RS variant in almost every family
  (Zone-Retest🕐DR +0.34, Washout🕐DR +0.54, RTB-Base🕐DR +0.42, QZ-Capit🏆RS +0.47, Atomic🏆RS💎 +0.36, D+L1🏆RS +0.57 vs
  parents −0.3..+0.1) — and the H2 switch targets are mostly those same variants. I.e. the switch mostly rediscovers the RS / DR
  gates that are already known from the 20-year retest, rather than adapting to the period.
- Per family: helps Atomic +0.57, D+L1 +0.59, Spring +0.80, QZ-Capit +0.45, G3 +0.33, Washout +0.36; hurts L43 −0.50
  (H2 −1.78) and Zone-Retest −0.07.
