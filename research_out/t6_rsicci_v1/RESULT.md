# T6_RSICCI_V1 — RESULT (spec 900e150) · 0/3

Book21 (v2.1), 2004-01-02..2026-10-28. T*→T6 events: MINE 89,595 · VERIFY 94,437 · HOLDOUT 51,599 (T5→T6 12.3k/12.9k/7.9k, T9→T6 14.7k/15.5k/7.6k). Shape-check pass share in RESULT.json.
Family A2 (no RSI/CCI filter): all +0.13 / +0.13 / +0.32 · T5 +0.13 / +0.36 / +0.59 · T9 +0.19 / +0.17 / +0.34 (MINE / VERIFY / HOLDOUT).

**First test** passed (spread 1.03 pp over 12 cells with n ≥ 300) → hypotheses run.

| H | cell picked on MINE | MINE A2 | VERIFY A2 | block bound | lift over zone | yrs | verdict |
|---|---|---|---|---|---|---|---|
| all | RSI<40 · CCI −100..0 | +0.66 | **−0.80** | −1.53 | −0.49 | 3/9 | NULL |
| T5 | RSI 50-60 · CCI −100..0 | +1.39 | +0.87 | −0.02 | +0.46 | 6/9 | NULL (bound ≤ 0; day bound −0.18) |
| T9 | RSI 40-50 · CCI <−100 | +1.29 | **−0.25** | −1.66 | −0.47 | 4/9 | NULL |

The MINE-best cells do not repeat: the cell that wins in one 9-year window is close to random in the next (grid in RESULT.json).
RSI-only / CCI-only bands of the picked cells are not better than both (CCI adds nothing robust over RSI).

**Post-hoc, NOT a verdict.** The double-oversold cell RSI < 40 & CCI < −100 (not the MINE pick — it lost to its neighbour by 0.03 pp) is positive in all three windows and above its own zone:
all +0.63 / +0.34 / +1.08 (zone +0.30 / −0.02 / +0.23) · T5 +1.01 / +0.65 / +2.16 · T9 +0.48 / +0.08 / +1.20. Seen after the fact → only a forward seal could confirm it.
