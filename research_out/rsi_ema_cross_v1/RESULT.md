# RSI_EMA_CROSS_V1 — 0/3 NULL (all three stopped at the first test)

Seal `331efa2943d7b2a7` (spec commit e63b8423). Book21 2004-01 … 2026-11, liquid-500 point-in-time, M2 market-excess,
matched to non-arm bars of the same RSI 5-pt bin × price band × ATR quintile. Entry next open, Book exit.

| | side | events (M∪V) | MINE | VERIFY | HOLDOUT 22-26 | Δ M∪V | block bound | years | verdict |
|---|---|---|---|---|---|---|---|---|---|
| H1 pullback reclaim (RSI ↑ E14, E34 ≥ 50, dipped < E34) | + | 96,699 | −0.03 | +0.15 | −0.01 | +0.06 | −0.28 | 9/18 | STOP → NULL |
| H2 bottom turn (RSI over both EMAs after < 40) | + | 54,737 | −0.10 | −0.20 | +0.20 | −0.15 | −0.53 | 5/18 | STOP → NULL |
| H3 overbought cross-down (from ≥ 70) | − | 24,958 | +0.25 | +0.00 | +0.08 | +0.11 | +0.69 | 9/18 | STOP → NULL (sign reversed) |

Notes
- The cross adds nothing beyond the RSI level it happens at; years split ~50/50, eras flip sign.
- Full universe (descriptive) agrees: H1 −0.11 / +0.23 / +0.11, H2 +0.14 / −0.28 / −0.10, H3 +0.21 / +0.16 / +0.24.
- H3 is not a veto: after an overbought cross-down the stock does slightly BETTER than other bars at the same RSI (momentum persistence).
- Overlap with an RSI-50 cross on the same bar: H1 27 %, H2 21 %, H3 0 %.
- RSI computed from Book21 closes (Wilder), warm-up 100 bars; mean RSI 50.4.

Decision: the RSI EMA lines stay display-only in the user's Pine; no chip, no veto.
