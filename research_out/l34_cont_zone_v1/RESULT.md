# L34_CONT_ZONE_V1 — 0/2 NULL, first-test STOP (seal 164c6dfc1d013fbd)

Counts IN / OUT: MINE 470 / 981 · VERIFY 828 / 1,603 · HOLDOUT 367 / 828. First test (a) VERIFY IN 828 ≥ 300 passed;
(b) VERIFY H1 +0.011 < +0.19 → STOP (H2 not read as a test).

| H1 continuity IN zone vs all bars (full universe) | mean | median | block bound | years | day-mean |
|---|---|---|---|---|---|
| MINE (seen) | +1.22 | −0.48 | +0.10 | 6/9 | +1.16 |
| **VERIFY (decides)** | **+0.01** | −1.57 | −0.88 | 4/9 | +0.39 |
| HOLDOUT (contaminated) | −1.17 | −3.54 | −3.04 | 2/5 | −1.53 |

Descriptive: OUT of zone vs all bars VERIFY +0.57 (bb −0.35) — the zone does not add, it subtracts; liquid-500 VERIFY IN −0.77 vs
OUT +2.01. Band 21-89 IN VERIFY −0.71, HOLDOUT −1.12. Zone type (post-hoc): ACC VERIFY −3.68 (n 97, median −7.2), REACC +1.61 (bb +0.32,
7/9, median −1.2) — same ACC < REACC direction as ZONE_ACCUM. The MINE zone lift was selection.
CAVEAT for project_l34_continuity: with trend-matched market-excess cells the continuity itself is ≈ 0 to negative in 2022-26
(OUT −0.07, IN −1.17; 21-89 IN −1.12) — the window it was discovered on. Not a test of the old edge (different definition / metric).
