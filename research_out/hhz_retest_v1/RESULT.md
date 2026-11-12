# HHZ_RETEST_V1 — 0/3 NULL (all three first-test STOP)
seal 505e8493c5cfed05 · Book60, 2004-21 (MINE 2004-12 / VERIFY 2013-21), HOLDOUT 2022-26 descriptive

| test | MINE | VERIFY | 2004-21 | bound | HOLDOUT | verdict |
|---|---|---|---|---|---|---|
| H1 retest held, k≥3 visits: M | −0.59 | −0.85 | −0.73 (raw +0.27, median −0.90, up 47.8 %) | block −1.37 · 7/18 years | +0.35 | NULL (STOP) |
| H2 retest k≥3 − retest k=1 | −0.41 | −1.17 | −0.82 | block −1.46 · 5/18 | +0.44 | NULL (STOP) |
| H3 retest (all) − breakout (all) | −0.02 | +0.18 | +0.09 | block −0.10 · 10/18 | −0.11 | NULL (STOP) |

**Ladder 2004-21 (descriptive).**

| visit k | zones reaching it | P(break on this visit) | failed breaks | held retest after break | breakout M | held-retest M (raw) |
|---|---|---|---|---|---|---|
| 1 (the pivot) | 1,023,554 | 18.1 % | 46 % | 28 % | −0.05 | +0.09 (+1.24) |
| 2 | 390,134 | 55.3 % | 45 % | 29 % | −0.22 | −0.14 (+0.85) |
| 3 | 46,269 | 52.0 % | 44 % | 29 % | −0.47 | −0.74 (+0.22) |
| 4 | 3,507 | 46.1 % | 46 % | 28 % | +0.29 (n small) | −0.12 (n 154) |
| 5+ | 252 | 42.1 % | 36 % | 27 % | −4.05 (n 22) | — |

**Notes.**
- **Direction is reversed from the support side.** More tests of the HH zone before the break means a **worse** retest: k=1 +0.09 → k=2 −0.14 → k≥3 −0.73. This holds in all bands, with top-20 tickers removed (−0.82), and in the eras where it is against: 2004-07 and 2018-21. Compare 🔁 Zone-Retest, where the 5th+ test of SUPPORT pays. Same law as the ZONE_RETEST mirror: retest is not direction-agnostic.
- **The zone does not wear out with tests.** Once price comes back (visit 2) the break chance is ~55 %, and it falls slightly with more visits (52 / 46 / 42 %). About 45 % of breakouts fail (close back ≤ HH before departing). A held retest follows in ~28 % of breakouts at every k.
- **Waiting for the retest vs buying the breakout:** +0.09 pooled, NULL. Both are ≈ market (breakout −0.16, retest −0.07).
- **Fama-MacBeth with 9 factors:** retest_all +0.24 / −0.10 / −0.84 (t ≤ 1.8) and retest k≥3 on ≤ 40 sampled days; nothing above the known factors.
- **Power:** H1 / H2 MDE ≈ 0.8-0.9 pp was declared. The observed effects are on the wrong side at −0.7 / −0.8, so the NULL is not a power artefact.
- **HOLDOUT 2022-26** k≥3 is +0.35 (n small). This is descriptive and does not reopen the claim.
