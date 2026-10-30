# RSI_CCI_DIV_V1 — RESULT · 0/6 (deciding first test STOP)

Sealed aa4b10b; one run (div.py).
- Pivots with a previous same-side pivot: LL 1.26 M, HH 1.11 M.
- Book2-eligible events after the shape-checked join on the confirmation bar (i+3): LL 616 k, HH 656 k.
- Arm shares:

  | side | NONE | CCI_ONLY | RSI_ONLY | BOTH |
  |---|---|---|---|---|
  | LL | 66 % | 10 % | 7 % | 16 % |
  | HH | 63 % | 12 % | 7 % | 18 % |

**First test (MINE): STOP.** Δ vs NONE in MINE:

| side | CCI_ONLY | RSI_ONLY | BOTH |
|---|---|---|---|
| LL | −0.01 | −0.16 | −0.06 |
| HH | −0.02 | +0.02 | +0.08 |

None reaches 0.5 in the claimed direction, so all six are NULL.

| test | Δ M∪V | MINE / VERIFY / HOLDOUT | years claimed side | verdict |
|---|---|---|---|---|
| LL CCI_ONLY (> 0) | −0.28 | −0.01 / −0.52 / −0.08 | 5/18 | NULL |
| LL RSI_ONLY (> 0) | −0.29 | −0.16 / −0.41 / −0.33 | 6/18 | NULL |
| LL BOTH (> 0) | −0.24 | −0.06 / −0.40 / −0.10 | 8/18 | NULL |
| HH CCI_ONLY (< 0) | +0.15 | −0.02 / +0.29 / +0.26 | 7/18 | NULL |
| HH RSI_ONLY (< 0) | +0.22 | +0.02 / +0.38 / +0.04 | 4/18 | NULL |
| HH BOTH (< 0) | +0.21 | +0.08 / +0.33 / +0.31 | 7/18 | NULL |

**Descriptive** (not tested in that direction):
- Every divergence arm sits on the WRONG side of the textbook reading:
  - a bullish divergence at an LL is slightly worse than an LL without it;
  - a bearish divergence at an HH is slightly better than an HH without it.
- The effect is small (|Δ| ≈ 0.2-0.3), near zero on MINE, and mostly VERIFY. It matches the 2026-07 finding that naked divergence was worse than its opposite cell, and it is consistent with "momentum persists, exhaustion is not a signal".
- Zone confound: LL CCI_ONLY sits in RSI < 30 for 37 % of cases, vs 15 % for NONE. In-zone it is still worse: RSI < 30 −0.49 vs −0.30, RSI 30-50 −0.01 vs +0.12.
- CCI_ONLY divergence size terciles show no monotone ladder (LL −0.31 / −0.13 / −0.16; HH 0.00 / +0.10 / +0.19).
- The naked 📐 definition (LL, RSI higher, RSI < 45) on 2004-21: A2 −0.26, n = 78 k (77.5 % BOTH, 22.5 % RSI_ONLY).

**Reading.**
- RSI/CCI disagreement at LL/HH carries no tradeable information.
- Divergence of either oscillator, or of both, is not a buy booster at lows and not a veto at highs on 20 years. If anything it leans slightly the other way.
- The screenshot pattern (CCI fading while RSI holds 66-69) = "advance slowing", which on average is followed by slightly *better*, not worse, Book returns.
