# BASE_RETEST_HIST_V1 — 0/3 SUPPORTED (H1 WEAK · H2 NULL · H3 WEAK), sealed eb1e4b8c7e59b044

The first test passed: H1 VERIFY +0.85 ≥ +0.19. None of the three clears the block bound on VERIFY 2013-21, which decides. Every sign is the same in all three windows.

M2 = market excess (Book exit). Differences are vs the same-day comparison set.

| | MINE 2004-12 (selection) | VERIFY 2013-21 (decides) | HOLDOUT 2022-26 | verdict |
|---|---|---|---|---|
| H1 quality retest − other retests | +1.58 (8/9 yrs) | **+0.85** (median +0.25, block −0.17, day +0.11, 6/9 yrs) | +1.51 (median −0.21, 4/5) | WEAK (2013-17) |
| H2 bad retest − others (veto) | −1.78 (8/9) | **−0.67** (median −1.42, block bound not clear) | −1.72 (block −0.42, 5/5) | NULL |
| H3 retest 1 − break, same family | +0.26 | **+0.32** (median −0.04, block −0.04, 5/9) | +0.38 (4/5) | WEAK (2018-21) |

## Descriptive
- **All retests:** MINE +0.02, VERIFY −0.21, HOLDOUT +0.35.
- **Quality retests:** +0.67 / +0.26 / +1.48. Medians −0.38 / −0.10 / −0.77, so the effect is tail-driven.
- **Bad retests:** −1.12 / −0.67 / −0.00. Medians −3.6 / −1.6 / −3.1.
- **H3, entry at the break vs the first retest:** VERIFY −0.42 vs −0.11; HOLDOUT −0.05 vs +0.33.
- **Quality by price band:** < $21 +2.5 / +1.7 / −1.5; $21-89 +0.31 / +0.08 / +1.83. **Weak years:** 2020 −3.71.
- **Lake match for CONSO:** MINE 0.944, VERIFY 0.856, HOLDOUT 0.804. Renamed symbols drop out.

## The user's own examples are both "bad"
VEEV 2026-07-09 and NTAP 2026-04-23 both:
- had no CONSO on the retest bar;
- had EMA200 still falling (turn200 −153 / −80).

Both went +41 % and +52 % (Book). Their kind of big winner sits in the right tail of the vetoed group: the vetoed group's mean is negative, but it contains the early-trend reversals.

## Reading
- The retest itself is still ≈ 0, as in the closed family.
- Separating good from bad retests points the right way in all three windows, but it does not clear the block bound in 2013-21. It is not proven.
- Retest beats break entry by ≈ +0.3 in every window, which is too small to clear the block bound.
- **Next steps, the user's decision:**
  - forward-seal H1 + H3 (the only honest path for a WEAK result);
  - and / or a display-only Bases chip "🔁 retest ✓ / ✕" with this caveat;
  - or close the study.

## Eras inside VERIFY
| | 2013-17 | 2018-21 | max one-year share of the edge |
|---|---|---|---|
| H1 | +1.55 (works) | −0.60 | 0.31 |
| H2 | −1.27 (works) | −0.08 | 0.26 |
| H3 | −0.02 | +0.76 (works) | 0.73 |

H1 and H2 live in 2013-17; H3 lives in 2018-21 and is carried by one year. All three are flagged "works only in some eras".
