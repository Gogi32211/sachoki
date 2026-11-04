# DYNAMIC_PROFILE_V1 — the edge as a time curve and as a function of conditions (descriptive, post-hoc, 2026-11-04)

run.py / run.out / RESULT.json / plot.py → dynamic_profile.png. Outcome Book21 A2 (60-bar trail exit), every fire, day-mean.

| signal | static | Kalman drift (pp/yr) | varies more than shuffled months? | changepoint segments (noise p95) | monthly autocorr lag 1 / 2 / 3 / 12 | same sign next year |
|---|---|---|---|---|---|---|
| Coil-Floor (2004-21) | +0.70 [+0.47,+0.94] | 5.8 | yes, p 0.003 | 6 (8) — within noise | +0.20 / 0.00 / +0.07 / −0.14 | 0.65 |
| Washout (2004-21) | −0.21 [−0.45,+0.03] | 3.7 | yes, p 0.003 | 3 (7) — within noise | +0.27 / +0.03 / +0.02 / −0.11 | 0.35 |
| E1 earnings (2013-23) | +1.39 [+0.73,+2.05] | 0.4 | no, p 0.44 | 5 (3) — COVID 2020-06..10 −6.6 | +0.14 / +0.06 / +0.04 / −0.02 | 0.80 |
| ↑↓↑ WICK (2004-26) | −0.14 [−0.33,+0.05] | 0.0 | no, p 1.0 | 1 (1) | +0.02 / −0.04 / −0.17 / −0.05 | 0.36 |

Regimes (SPY close vs EMA200 × 20-day realised vol vs its 252-day median; day-mean A2 [95 %]):

| signal | SPY↑ vol low | SPY↑ vol high | SPY↓ vol low | SPY↓ vol high |
|---|---|---|---|---|
| Coil-Floor | +0.98 [+0.66,+1.31] | +0.64 [+0.15,+1.14] | −1.12 [−2.33,+0.09] (128 d) | +0.26 [−0.14,+0.65] |
| Washout | −0.18 | −0.29 | −0.51 (127 d) | −0.09 |
| E1 | +1.39 [+0.54,+2.23] | +1.21 [+0.11,+2.32] | −1.62 (22 d) | +2.45 [−0.33,+5.23] |
| ↑↓↑ | +0.02 | −0.14 | **−1.85 [−2.84,−0.85]** (189 d) | −0.27 |

- Two kinds of signal. STATIC: E1 and ↑↓↑ — Kalman finds no drift beyond noise, the one 20-year number is the right summary
  (E1 a stable +1.4 except the COVID months; ↑↓↑ a stable ≈ 0). VARIABLE: Coil-Floor and Washout — the monthly edge swings
  far more than shuffled months (±2-4 pp waves), Coil-Floor's +0.7 is an average over good stretches and crash months
  (2009-03..08 −4.9, 2019-05..2021-03 −0.4, 2021-04..09 +4.0).
- The variation is NOT forecastable from the recent past: lag-1 monthly autocorr (+0.2..+0.27) is the overlap of 60-bar
  outcomes of neighbouring months; from lag 2 it is ≈ 0 and at 12 months slightly negative; changepoint segments are within
  what shuffled months produce. So "weight a setup by its last months" would chase noise (cf. persistence 0.35-0.65).
- The usable dynamic information is CONDITIONS, not recency: every one of the four is worst in "SPY↓ · vol low" (a quiet,
  grinding downtrend): −1.12 / −0.51 / −1.62 / −1.85. Few days (22-189, probably few episodes) and post-hoc → a candidate
  for a sealed cross-book regime veto, not a rule.
- Caveats: Gaussian Kalman is pulled by outlier months (2009, 2019-04 +10.9, COVID); Washout here is every raw fire (no gates);
  E1 covers 2013-23 only.
