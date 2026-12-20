# TOUCH_CAL_V1 — H1 PARTIAL · H2 NULL (seal 725fb325367899b1)

**H1_TOUCH_CAL = PARTIAL.** ECE ≤ 2 pp everywhere in VERIFY (0.68-1.17), 15/17 years ±4 pp (bad: 2008 dn20 −13.1, 2009 +9.2),
vol buckets 0-3 within ~1 pp. All 9 failing cells are VB4 (σ ≥ 4 %/day): VERIFY over-predicts down-touches by +4-5 pp
(dn20 h20 pred 30.1 / real 25.8), up-touches under by 2-3 pp; HOLDOUT VB4 the reverse (dn20 h20 30.7 / 34.7). Very-high-vol
down-touch risk is era-dependent (± ~5 pp), not a stable bias.

| h=20 VERIFY | pred | real | ECE |
|---|---|---|---|
| ↑+10 % | 28.5 | 28.5 | 0.68 |
| ↓−10 % | 27.3 | 27.1 | 0.71 |
| ↑+20 % | 9.6 | 10.1 | 0.93 |
| ↓−20 % | 9.1 | 8.5 | 0.80 |
| ↑+30 % | 4.2 | 4.6 | 0.82 |
| ↓−30 % | 3.6 | 3.2 | 0.86 |

HOLDOUT (descriptive) h20: ↑+20 13.6/13.8, ↓−20 12.3/12.8, ↓−10 33.6/35.8 (ECE 2.29).

**H2_DIRECTION = NULL** (first test passed: only 20 % of MINE rows in 48-52 %). State-cell P(up) is WORSE than the
unconditional base rate: Brier gain MINE −0.00036, VERIFY −0.00017, block −0.0016, skill −0.07 %. HOLDOUT +0.5 % (descriptive,
2022-26 era). P(up) is not displayed.

Notes: T_C (state cells) ≈ T_VB Brier (no gain, consistent with CONE_CAL H3). Split-seam sensitivity: dn20 diff +0.68 pp.
Delisting censoring 0.9 / 1.3 % of rows (biases down-touch realized LOW).
