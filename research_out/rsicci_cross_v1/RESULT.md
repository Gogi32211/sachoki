# RSICCI_CROSS_V1 — RESULT (spec 9eb26ed) · STOP, 0/3

Book21 (v2.1), 2004-01-02..2026-10-28. Transition X (RSI>50 & CCI>0 first jointly true): MINE 261,708 · VERIFY 308,993 · HOLDOUT 169,386.

**First test → STOP** (no variant ≥ +0.3 on MINE): H1 −0.05 · H2 (on T6) −0.18 · H3 (after RSI<40 & CCI<−100 within 20 bars) −0.01.

| H | MINE | VERIFY | HOLDOUT | MV mean | block bound | yrs | verdict |
|---|---|---|---|---|---|---|---|
| H1 X | −0.05 | −0.09 | +0.04 | −0.07 | −0.18 | 6/18 | NULL |
| H2 X on T6 | −0.18 | +0.14 | −0.03 | −0.02 | −0.32 | 9/18 | NULL |
| H3 X after deep oversold | −0.01 | −0.26 | +0.04 | −0.14 | −0.32 | 9/18 | NULL |

Controls (MINE / VERIFY / HOLDOUT A2): already in zone −0.20 / +0.07 / +0.11 · RSI-only cross +0.01 / +0.30 / +0.07 · CCI-only cross −0.00 / −0.59 / −0.32 · same-bar double cross +0.06 / −0.15 / −0.01 · RSI first then CCI −0.07 / +0.34 / +0.20 · CCI first then RSI −0.20 / −0.60 / −0.07 · all T6 +0.13 / +0.13 / +0.31 · T6 on the transition bar −0.18 / +0.14 / −0.03.
Median A2 of every variant ≈ −1.4..−1.8 (typical trade loses vs its control).

Reading: the joint transition is the market's baseline (U ≈ 0); it does not help T6 (T6 on the transition is worse than T6 overall) and does not confirm a deep-oversold dip. Matches RSI-50-cross NULL (2026-07). Price bands flat (RESULT.json).
