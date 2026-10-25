# CHIP_CENSUS_V2 — WVF + PEN (seal e0573e49676dc4d9, k=2)

The two 523-row chips left out of CHIP_CENSUS_V1, same protocol (onset event, Book exit, ATR-matched control,
day-clustered bootstrap, alpha 0.05/2).

| chip | n VERIFY | VERIFY pp [95 % band] | MINE pp | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|---|
| WVF (pb_wvf_confirm) | 49,154 | +0.12 [−0.38, +0.64] | +0.19 | −0.21 / +0.60 / −0.08 | **NEUTRAL** |
| PEN (pb_macro_penalty) | 43,399 | +0.29 [−0.16, +0.76] | +0.44 | +0.03 / +0.17 / +0.89 | **NEUTRAL** |

Descriptive (not part of the verdict, uncorrected):
- inside Edge-board fires, VERIFY, fires WITH the chip onset minus fires without: WVF +0.10 [−0.49, +0.69];
  PEN +0.67 [+0.07, +1.23] (n 12,835) — a "penalty" chip that is, if anything, slightly favourable inside Edge
  (consistent with "buy weakness"); a hint only, would need its own sealed test.
- price bands VERIFY: WVF $8-21 +0.26 / $21-89 −0.08 / $89+ +0.35; PEN +1.06 / +0.10 / −0.03.

Consequence: none. Neither chip is a buy or a veto; nothing changes in the Brain or the Superchart.
Note: PEN is used as a −15 % score penalty in turbo_engine / prebreak scores — this run does not support PEN as a negative.
