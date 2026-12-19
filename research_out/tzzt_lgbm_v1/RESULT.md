# TZZT_LGBM_V1 — 0/2 (H1 WEAK = the TZZT era level, not selection; H2 NULL)

Seal `7020b2b361559e40` · LightGBM over 2,904 lake-signal columns + 7 code columns, trained on 2004-12 TZZT only (in-sample AUC 0.80).

| | VERIFY 2013-21 | HOLDOUT 2022-26 | verdict |
|---|---|---|---|
| H1 per-day TOP 20 % − other T (pp) | +0.29 (block −0.01, day +0.07, 7/9 yrs, works 2013-17 only) | −0.05 | WEAK (era) |
| H2 TOP − same-day other TZZT (pp) | +0.12 (block −0.19) | −0.03 | NULL |
| AUC out of sample | 0.524 | 0.540 | |
| x by score quintile Q1 → Q5 | **+0.40** / +0.09 / +0.07 / +0.20 / +0.29 (Q5−Q1 −0.11) | −0.11 … −0.05 | no ranking |
| raw win % Q1 → Q5 | 50 → 58.5 | 41 → 50 | |

- The model learned 2004-12 (AUC 0.80) and forgot it out of sample (0.52-0.54): the classic overfit picture.
- H1's +0.29 is the level of ALL TZZT bars in 2013-21 (TZZT_RECLAIM_V1 VERIFY +0.22); the bottom quintile is even higher (+0.40). Not selection.
- Raw win rate rises Q1 → Q5 (+8 pp) but the matched excess does not: the picks go up more often by less — no money.
- Code-only and signal-only models: same picture (HOLDOUT Q5−Q1 +0.02 / +0.50 with non-monotone ladders).
- Checks: volatility beta none (TOP ATR 2.26 % vs cell 2.25 %, ATR-decile re-match +0.28); no pivot-run atoms in the top 25; top features = the TZ codes, ATR quintile, BUY v2, UV3 — causal.
- Fifth closed attempt to filter reversals with our signals (REVERSAL_ANATOMY, BOTTOM_EVIDENCE, UP_COMBO, EDGE_BOOSTER).
