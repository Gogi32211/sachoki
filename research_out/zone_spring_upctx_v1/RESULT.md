# ZONE_SPRING_UPCTX_V1 — 0/2 NULL (seal 9e8d3e4e8ae610ba)

First test: (a) overlap with daily reclaim 48.5 % (< 80 %, SPRING1M ⊂ reclaim → not redundant) · (b) VERIFY H1 +0.219, n 4,647 → passed.

| test | VERIFY mean | median | drop-top-3 | block bound | day bound | years | MINE (seen) | HOLDOUT | verdict |
|---|---|---|---|---|---|---|---|---|---|
| H1 spring in UP ctx vs in-box UP-ctx rows | +0.22 | −2.03 | −0.09 | −0.55 | −0.49 | 5/9 | +0.06 | +0.31 | NULL |
| H2 vs spring in DOWN/NEUTRAL ctx | +0.19 | −2.08 | −0.12 | −0.66 | −0.56 | 7/9 | −0.25 | +0.24 | NULL |

Mean > 0 is tail only (median −2, drop-top-3 < 0). Liquid-500: VERIFY −0.27 (1/9 years).

Descriptive (post-hoc, not decisions): weak exits (< 0.75 ATR & vol < 1.5×) VERIFY +1.12, block bound +0.07, 7/9, but MINE +0.07,
HOLDOUT +0.83 with 2/5 years, median −1.8 → fragile; return lag 1-2 VERIFY +0.70 vs lag 3-5 −0.37; REACC −0.50 (1/9), UP_MIXED +0.86;
band 21-89 +0.71 (8/9) but MINE −0.36. None replicates across windows.
