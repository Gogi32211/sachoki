# BOX_LOWER_V1 — H1 FORWARD_CANDIDATE (seen data), H2 NULL, H3 WEAK

Seal 8d2c393165a6ff95 (spec commit 330c21b). Lake A_book60, L = 40.
- LOWER = the first close in the lower third of a wide high base (15-35 %).
- CONTROL = the same in a non-wide trend context (74 % tight < 15 %, 26 % trend > 35 %).

| | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 | pooled | block bound | yrs + | top-20 out | label |
|---|---|---|---|---|---|---|---|---|
| H1 LOWER − same-month CONTROL | +0.55 | +0.48 | +0.35 | +0.52 | +0.13 | 13/18 | +0.35 | FORWARD_CANDIDATE |
| H2 FMB b (ret60/RSI/dd60/band/ATR) | −0.52 | +0.18 | +0.32 | −0.15 (t −0.7) | — | 13/23 | — | NULL |
| H3 LOWER without Edge in t−5..t | +0.41 | +0.91 | +0.29 | +0.68 | +0.03 | 10/18 | +0.29 | WEAK (2021 +4.0, year share 0.40) |

**Raw A.**

| arm | MINE / VERIFY / HOLDOUT | medians |
|---|---|---|
| LOWER | +0.65 / +0.85 / +0.69 | −2.3 / −1.4 / −3.4 |
| CONTROL | 0.00 / +0.32 / +0.03 | — |
| CONTROL tight (< 15 %) | −0.09 / +0.23 / +0.03 | — |
| CONTROL trend (> 35 %) | +0.40 / +0.79 / +0.05 | — |

**Caveats against building.**
- **H2 NULL.** Once pullback depth (dd60), momentum (ret60) and RSI are controlled, the wide box adds nothing (MINE b −0.52). The H1 gap is the profile of the dip, not the box.
- **No plateau.**

  | L | MINE | VERIFY | HOLDOUT |
  |---|---|---|---|
  | 30 | +0.20 | +0.89 | +0.77 |
  | 50 | +0.13 | +0.20 | −0.58 |

- **Tail-driven.** Top-20 removed is +0.35 (< +0.5), and medians are negative.
- **Power.** A forward read at 750 event-days has MDE 1.32, so it would be a sign check only.

**Descriptive.**
- Edge overlap 43 %. With Edge the result is +0.73 / +0.82 / +0.88; Zone-Retest overlap +1.00 / +0.87 / +1.24.
- Box age > 40 days: +1.23 / +1.14 / +0.84. Distance to box low: no monotone pattern.
