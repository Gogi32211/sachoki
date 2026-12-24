# T9_BREAK_V1 — 0/3 NULL: buying the upward break of a T9 does not beat the market, and T9 adds nothing to the break

Seal `17841ba13359df9d`. Universe ≥ $8 and ≥ $10M/day, entry next open, Book exit, percentage points; pooled = 2004-21.

| test | pooled (block bound) | 2004-12 | 2013-21 | 2022-26 (reported) | years + | verdict |
|---|---|---|---|---|---|---|
| **H1** T9 break vs the market (141,522) | **−0.135** (−0.261) | −0.245 | −0.048 | −0.083 | 6/18 | NULL — first-test STOP |
| **H2** T9 break vs the same break after an ordinary green bar (134,654) | **−0.036** (−0.163) | −0.065 | −0.012 | −0.224 | 10/18 | NULL — first-test STOP |
| **H3** the same with RS ≥ 21 bars + floor (10,677) | **+0.143** (−0.298) | +0.211 | +0.075 | −0.508 | 12/18 | NULL — day bound −0.305 |

## Descriptive (no verdict)
- Raw return of a T9 break +0.96 % (win 49.4 %, median −0.19 %); an ordinary break +1.04 %; both are below the market (−0.135 / −0.094).
- **Stop under the pattern is worse:** −0.91 vs the market (all three windows negative), win 24.9 % instead of 49.4 %.
- **A down-break is not a warning:** T9 failures did +0.14 vs the market (CI 0.01 … 0.26; 2022-26 +0.32) and +0.21 vs ordinary failed greens
  (CI 0.07 … 0.35; +0.07 / +0.33 / +0.18). Up-break vs down-break in the same cell −0.16 (CI −0.55 … +0.19). Post-hoc and small; not a rule.
- The fastest break (the day after T9) is the worst: −0.22 vs the market; after 2 / 3 bars −0.09 / +0.02.
- L34 on the T9: −0.05 vs the market. Bands: < $21 −0.49, $21-89 −0.11, ≥ $89 +0.20 (CI −0.05 … +0.45).
- RS + floor T9 break vs the market +0.20 (CI −0.11 … +0.51); the ordinary RS + floor break +0.10 (2022-26: +0.66 vs +0.72) — whatever is there belongs to RS + floor.
- Simulator check: the copied exit reproduces trail_v2 exactly (max difference 1e-14). A noise-only dry run gave ≈ 0 in every test.

Conclusion: the T9 break is closed (no retuning of days or levels). No live rule changed.
