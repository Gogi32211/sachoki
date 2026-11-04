# WICK_WP_WC_V1 — 0/4, all STOP (seal 03b70cf28c025edf)

The app's own wick_engine.compute_wick on the stitched 20-year frame (DOCU 2026-02 chips identical to the Superchart), 14.3 M
eligible bars; 20-bar cooldown per ticker. A2 = Book exit excess vs date × band × ATR set.

| | arm | side | MINE | VERIFY | HOLDOUT | pooled M+V | years | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 | WP↑ | + | −0.02 | +0.01 | +0.00 | −0.00 (330k) | 7/18 | **STOP** |
| H2 | WC↑ | + | −0.13 | −0.16 | +0.02 | −0.14 (256k), block −0.24 | 3/18 | **STOP** (backwards) |
| H3 | WP↓ | − | −0.03 | +0.00 | +0.02 | −0.01 | 12/18 | **STOP** |
| H4 | WC↓ | − | +0.07 | +0.08 | +0.04 | +0.07 | 6/18 | **STOP** (wrong side) |

WC vs same-date plain breakouts (PC): WC↑ +0.02 / −0.11 / −0.01, WC↓ −0.05 / +0.06 / +0.04 → the wick pattern adds nothing to
the breakout; WC↑ ≈ the plain up-breakout (bo_up −0.06 / −0.16 / −0.15 = strength chase loses), WC↓ ≈ plain down-break (+0.09 / +0.06).
Descriptive 🕯 W2 (relative rule): every cell within ±0.21 (↑↓▼ +0.08 / +0.07 / +0.14 the largest stable one) — no shape, position
or colour pair moves the outcome. Bands: WC↑ worst at ≥ $89 (−0.31).
Verdict: the two-candle opposite-wick pattern is a coin-flip on 1D; its confirmation is a breakout chase.
