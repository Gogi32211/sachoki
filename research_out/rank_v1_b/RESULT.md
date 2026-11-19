# RANK_V1 · B — OLD vs CLEAN head-to-head · READ 2026-11-19

**VERDICT (sealed rule): OLD stays in production.** All five conditions fail, and CLEAN is slightly
*worse* than OLD on ordering.

**⚠️ Larger finding, outside the decision rule: on this window BOTH tables rank BACKWARDS.**

Spec: `RANK_V1_B_SPEC.md` + `RANK_V1_B_AMENDMENT_1.md` + `RANK_V1_B_AMENDMENT_2.md` (4178631).
Evaluator: `b_eval.py` (069bc54), committed before the run. Artifacts re-hashed: OLD `332a0dd7…`, CLEAN `4c248a0b…`.

## Cohort

`sig_date` 2026-08-05 … **2026-08-24** is the fully matured window.

| | |
|---|---:|
| sessions | 14 |
| fires | 12,187 |
| usable fires | 11,872 (97.4 %) |
| unusable (data gaps) | 315 |
| ticker-days | **6,895** |
| tickers | 2,629 |
| ticker-days per day | 422–613 (all-fire ticker-days) |

The cohort is rebuilt on 11-18 data, in the study dir. Raw returns are `mtm_60`. Edge is measured
against the same-day median.

## Primary (current production candidate set) · pp, 90 % CI by date

| | OLD | CLEAN | paired CLEAN − OLD | days CLEAN > OLD |
|---|---|---|---|---|
| per-day Spearman | **−0.072** [−0.096, −0.051] · 0/14 days > 0 | **−0.084** [−0.110, −0.061] · 0/14 | −0.012 [−0.016, −0.007] | 1/14 |
| Q5 − Q1 | −2.55 [−3.79, −1.30] | −3.03 [−4.43, −1.64] | −0.48 [−1.05, +0.08] | 5/14 |
| top decile vs pool | **−4.46** [−6.00, −2.96] | **−4.84** [−6.28, −3.49] | −0.39 [−0.77, +0.02] | 4/14 |
| top-1 | −10.1 | −4.8 | +5.3 [−3.6, +15.1] | 4/14 |
| top-3 | −6.7 | −7.6 | −0.9 | 2/14 |
| top-5 | −5.8 | −5.5 | +0.3 [−1.4, +1.9] | 4/14 |

- **Liquidity strata** (top decile vs pool, OLD / CLEAN):
  - Q1 low: −1 / −1
  - Q2: −3 / −4
  - Q3: −6 / −6
  - Q4 high: −7 / −8

  The inversion is worst in liquid names.
- **Fallback:** cell 99.4 %, global 0.6 % (`H1-bottom`).
- **Concentration:** the top 10 tickers account for 6 % of top-decile rows.
- **Outlier-day check:** dropping the 2 largest-|diff| days leaves the top-decile difference at −0.18 pp.

**Conditions C1–C5: all False → OLD stays.** By the frozen rule this is a tie / indeterminate result:
the paired top-decile CI touches +0.02, so OLD is not "clearly better".

## Sensitivities (descriptive, pre-declared)

- **AMENDMENT_2, −H1-bottom −🧱OB:** identical. OLD stays.
- **AMENDMENT_1, −ppr×NS:** the top-decile difference is −0.41 [−0.78, −0.02], and the label flips to
  "OLD clearly better". This is a caveat only. The primary decides.

## What this means

1. **Which table:** OLD. Removing the June–July censoring from the training labels did not improve
   ordering, and on Spearman it made it slightly worse (1/14 days better).
2. **Whether ranking works:** B was not designed to answer this, but the result cannot be left
   unsaid. On 14 out-of-sample days both tables order the pool backwards on every day. The top decile
   trails the pool by ~4.5 pp over 60 bars.
3. **How strong the inversion evidence is:** weak. The 14 days lie in one three-week window (Aug
   2026) with overlapping 60-bar outcomes, so this is effectively **one** market period. The earlier
   walk-forward was 10/13 folds positive. This window agrees with RANK_POOL_V1 ("nothing ranks inside
   the daily pool") and with the 2024-26 dip-vs-momentum flip.
4. **Status:** B was a selection holdout. No artifact was refitted, no threshold was changed, and
   nothing was deployed.
