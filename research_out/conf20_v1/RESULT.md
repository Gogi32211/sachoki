# CONF20_V1 — RESULT · 2/3 by the sealed rule (H1 IC PASS, H3 veto PASS, H2 booster FAIL). A post-hoc placebo diagnostic halves the effect.

Sealed c56b838; one run (run.py), then a post-hoc diagnostic (diag.py, DIAG.json).
- 12.78 M eligible bars scored.
- TRAIN sample 1.45 M × 206 usable features. Stability selection gave 20 features (all 20 selected in ≥ 7 of 9 folds).

**The model** (weights from TRAIN 2004-12 only; negative = worse):

| feature | β | TRAIN prevalence |
|---|---|---|
| wyc=MKDN (markdown phase) | −0.77 | 38 % |
| dip c<e20 up | −0.49 | 25 % |
| conso | +0.41 | 74 % |
| RSI60+ | −0.34 | |
| RSI50-60 | −0.34 | |
| cci (signal) | +0.33 | |
| CCI<−100 | +0.25 | |
| L=L3 | −0.22 | |
| CCI>100 | −0.19 | |
| fbo_bear | −0.18 | |
| CCI0..100 | −0.17 | |
| gap=G3 | −0.13 | |
| fly_abcd | +0.11 | |
| CCI−100..0 | +0.10 | |
| l2 | −0.09 | |
| w2_accum | +0.09 | |
| z | −0.07 | |
| bf_buy | −0.06 | |
| vol=N | +0.04 | |
| RSI30-40 | +0.02 | |

- It is mostly a **state** model: Wyckoff phase, RSI and CCI bands, the consolidation flag. Signals play a small part.
- Its correlation with the old CONF on TEST is 0.02, i.e. unrelated.

**First test (TRAIN, in-sample):** top − bottom decile = +1.17 pp ≥ 1.0 → pass.

| test (judged on TEST 2013-21) | result | TRAIN / HOLDOUT | verdict |
|---|---|---|---|
| H1 daily rank IC | **+0.048**, bound +0.037, 9/9 years; placebos 0.020-0.035 (max 0.035) | 0.035 / 0.045 | **PASS** |
| H2 top decile − all | +0.24, bound +0.05, 6/9 years | +0.33 / +0.24 | FAIL (< 0.5) |
| H3 bottom decile − all | **−0.83**, bound −0.52, 9/9 years (every year −0.42…−1.42) | −0.84 / −0.44 | **PASS** |

**Decile ladder** (A2 by TRAIN-cut bin):
- TEST: −0.80 · −0.48 · +0.08 · +0.14 · +0.07 · +0.09 · +0.26 · +0.26 · +0.28 · +0.28. Monotone, with the action in the bottom two bins.
- HOLDOUT: −0.38 · −0.37 · +0.08 … +0.30.
- Price bands (TEST bottom): $8-21 −0.65 · $21-89 −0.86 · ≥ $89 −1.21.
- The old CONF's daily IC on the same bars: TRAIN 0.001 / TEST 0.007 / HOLDOUT 0.023. It confirms CONF_HIST_V1: the old CONF has no out-of-sample information.

**Post-hoc diagnostic (not part of the sealed test; it weakens the reading).** Five models fit on within-date-permuted TRAIN targets (pure noise) score as follows:

| | TEST bottom decile | TEST top decile | HOLDOUT bottom decile |
|---|---|---|---|
| placebos | −0.29…−0.47 | +0.08…+0.26 | −0.08…−0.46 |
| CONF20 | −0.83 | +0.24 | −0.44 |

- Any low-scoring mix of these features already under-performs in 2013-26. The baseline "−ATR% inside the matched ATR quintile" gives a bottom of −0.47 on TEST and −1.10 on HOLDOUT, so part of it is residual volatility.
- **Placebo-adjusted, CONF20's own contribution is about −0.4…−0.5 pp on the bottom decile in TEST, and about 0 in HOLDOUT. IC is about +0.015…+0.03 above the placebos.**

**Reading.**
- The first score in this programme to pass an out-of-sample test that the model never saw: trained on 2004-12, it ranks 2013-21 every single year.
- But the honest size is small. The veto tail is worth about −0.4…−0.5 pp beyond what random feature mixes and residual volatility give, and that edge does not show beyond the placebos on 2022-26.
- It is a **WEAK veto candidate**, not a booster. Next honest step: forward-seal it (frozen weights, read ≥ 2027-04-01), with the placebo-adjusted bar written into that seal.
- Any display or Brain use is the user's decision.
