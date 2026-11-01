# SI_VETO_V1 — result (2026-11-01, spec 7640231, one run)

**Verdict: all NULL (0/3).** Short interest does not tell a good long candidate from a bad one.

| test | MINE 2018-21 | VERIFY 2022-24 | HOLDOUT 2025-26 | MINE∪VERIFY | years right sign | verdict |
|---|---|---|---|---|---|---|
| H1 high DTC (Q5) → veto | +0.08 | −0.12 | +0.08 | −0.00 | 4/7 | NULL |
| H2 rising SI (Q5) → veto | −0.30 | +0.27 | −0.13 | −0.07 | 4/7 | NULL |
| H3 low DTC (Q1) → booster | −0.55 | +0.97 | +0.68 | −0.23 | 4/7 | NULL |

T0 passed on the DTC spread (MINE Q5−Q1 = +0.63) — but in the opposite direction to the hypothesis (LOW DTC worst), and the
within-pool spread flips sign later (VERIFY Q5−Q1 −1.09, HOLDOUT −0.60). No stable ordering.

## Caveat that matters for reading the windows
The pool after 2021-09 comes from the live edge_replay frame (udn_confirm_v1 fires), i.e. tickers listed TODAY — survivorship.
The SX control uses every frame bar (delisted included). That lifts every post-2021 pool quintile (+0.1..+1.0). The within-pool
quintile contrasts are not affected by that lift, and they flip sign between eras → the NULL stands either way.

## Descriptive (not sealed, not usable without a new seal)
Universe (all eligible bars, size-matched SX): the LOWEST-DTC quintile under-performs in all three windows
(−0.93 / −0.82 / −1.96); the highest DTC does not (+0.05 / −0.34 / +0.32); rising SI Q5 slightly negative (−0.43 / −0.10 / −0.77).
Low DTC = little short interest relative to volume — likely heavily traded, story / new-listing names; our pool does not show it.
