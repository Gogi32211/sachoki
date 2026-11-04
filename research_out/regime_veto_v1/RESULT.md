# REGIME_VETO_V1 — 0/2 STOP (seal a7a98333b630c63e)

"SPY close < EMA200 and 20-day realised vol ≤ its 252-day median" is NOT a veto for the edge book. The rest of the book
(Coil-Floor and Washout excluded) is slightly BETTER on those days, in both periods.

| | regime days | book day-mean A2 on regime days | other days | delta |
|---|---|---|---|---|
| DISCOVERY 2004-21 (first test, needs ≤ −0.25) | 136 | +0.25 | +0.02 | **+0.23** → STOP |
| CONFIRM 2022-26 | 61 | +0.53 | +0.32 | **+0.21** (episode-boot upper +1.13, calendar-shift placebo p 0.78, 1/5 episodes below) |
| H2 breadth, prod codes ≥ 30 regime fires | 35 codes | 69 % negative | placebo p 0.19 | STOP |

CONFIRM episodes: 2022-08 +0.37 · 2022-12..2023-01 +0.45 · 2023-02..03 +0.22 · 2023-10 +0.41 · 2023-10..10 +2.19.
DISCOVERY episodes: 2004-07..08 −0.85, 2008-04..07 −0.05, 2009-04..07 +0.77 (the biggest), the rest small.
Regime cells (day-mean A2): DISCOVERY SPY↑ low −0.00 / SPY↑ high +0.06 / SPY↓ low +0.25 / SPY↓ high +0.03;
CONFIRM +0.26 / +0.22 / +0.53 / +0.59. Raw R2 delta +3.2 / +0.8 (the market itself rebounds after these quiet declines).

- The DYNAMIC_PROFILE_V1 pattern (all four profiled signals worst in this regime) was specific to those four (2009 junk rally hit
  Coil-Floor, 2004 / 2008 hit Washout) — it does not generalise to the book. A post-hoc pattern seen on four signals in a
  cell of ~130 days / ~2 big episodes was exactly the kind that dies out of sample.
- Process note: spec.json used "verdict" instead of the "bar" key (seal.py WARN); the verdict rule is fully stated there.
