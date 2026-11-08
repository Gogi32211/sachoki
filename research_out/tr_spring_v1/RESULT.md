# TR_SPRING_V1 — 0/3 NULL

Seal ef97f9f9062cc975 (spec commit 869f3fe). The app's 🏛 TR (tr_range.py sha 193d837e72992e86) was run on every lake chain 2004-26. Lake A_book60.

**First test.** All springs, MINE: +0.250. This is exactly at the bar, so it passes.

| | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 | pooled | block | yrs + | top-20 out | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 SPRING ↑ (after rise), A | +0.24 (med −1.65) | +0.04 (−1.66) | +0.51 (−2.81) | +0.13 | −0.14 | 11/18 | −0.07 | NULL; FMB b −0.20 (t −1.0) |
| H2 SPRING ↑ − same-month ↓ | **−0.29** | +0.76 | +0.95 | +0.28 | −0.16 | 12/18 | +0.08 | NULL (era flip at 2013) |
| H3 SPRING − same-month Zone-Retest | −0.02 | −0.04 | −0.16 | −0.03 | −0.18 | 9/18 | −0.14 | NULL (spring ≈ ZR) |

**Raw A by context.**

| context | MINE / VERIFY / HOLDOUT |
|---|---|
| ↑ | +0.24 / +0.04 / +0.51 |
| ↓ | +0.35 / −0.34 / −0.41 |
| flat | −0.10 / +0.05 / +0.56 |

Medians −1.6 … −3.4 everywhere.

**Descriptive.**
- **Splits:** no stable winner in first vs repeat, depth, FLOOR (touch) vs plain low, impulse vs drift, or age. Each split flips sign between windows.
- **Exits (fade-strength law again):**

  | event | MINE / VERIFY / HOLDOUT |
  |---|---|
  | SOS (exit up) | −0.30 / −0.18 / 0.00 |
  | SOW (exit down) | +0.32 / +0.14 / +0.30 |
  | ATTACK↑ | +0.25 / −0.11 / +0.25 |

- **The old W2 spring is a different object:** only 0.4 % of TR springs are W2 springs.
- **MDE:** 1.1 at 750 days.

**Reading.**
- The 🏛 TR spring is a generic dip: it is worth what a Zone-Retest is worth (≈ +0.2, medians negative).
- Context (↑ vs ↓) helps only in the 2013+ momentum era, the same flip as EMA89_GATE_V1.
- TR stays a description in the app; the tooltip is updated with this result.
