# RSI_EMA_CROSS_V2 — 0/3 NULL (2nd trial of the family: RSI-based EMA34 / EMA89)

Seal `7e53c6a667145f0f`. Same design as V1 (seal 331efa2943d7b2a7, 0/3); α = 0.05/6.

| | side | events (M∪V) | MINE | VERIFY | HOLDOUT 22-26 | Δ M∪V | block bound | years | verdict |
|---|---|---|---|---|---|---|---|---|---|
| H1 pullback reclaim (RSI ↑ E34, E89 ≥ 50, dipped < E89) | + | 82,505 | +0.25 | +0.11 | +0.07 | +0.18 | −0.27 | 9/18 | NULL |
| H2 bottom turn (over both after < 40) | + | 38,138 | −0.15 | −0.25 | −0.15 | −0.20 | −0.64 | 8/18 | STOP → NULL |
| H3 overbought cross-down (from ≥ 70) | − | 12,213 | +0.37 | +0.01 | +0.08 | +0.16 | +0.91 | 9/18 | STOP → NULL (reversed) |

Notes
- H1 passed the first test (MINE +0.25) and stays positive in all three windows, but it is small (+0.18 < 0.19), the years split 9/18
  and the mean is carried by 2007 (+2.2), 2008 (+1.3) and 2021 (+2.0); day bound −0.00, block bound −0.27. Same shape as the price
  EMA89 reclaim (EMA34_89_V1 H3: real but small tilt, killed on cost) — the pullback law, not a new edge. ≥ $89 band −0.19.
- H2 is mildly negative in every window (bottom turn over the slow EMAs comes late).
- H3 reversed again: overbought RSI falling under its EMA34 → slightly BETTER than the same RSI level (momentum persistence).
- Family verdict (V1 + V2, 6 tests): no RSI-vs-own-EMA cross carries edge beyond the RSI level. Display only.
