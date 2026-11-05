# VETO_HOLDOUT_V1 — sealed 2026-11-05

**Question.** The L4 discovery engine (batch `20261105_rw`) found five vetoes on 2004-22 that pass replication (7 rolling
validate folds), factor-free A_idio, leave-one-out, price bands, junk / winsorised and the cyclic-shift placebo (p 0.005),
with FDR q ≈ 0 but Romano-Wolf 0.077-0.38. Do they stay bad in the HOLDOUT 2023-26, which no miner and no gate ever read?

**Unit.** Book60 A (trade minus the same date × band × ATR-quintile cell mean), day-mean, lake outcomes (= Book21 unit).

| H | combination | note |
|---|---|---|
| H1 | G3→G3 | HOLDOUT uses prod code `EDGEP:G3²` (hist book ends 2021-09; 65 % / 83 % overlap 2021-08/09) |
| H2 | PHYS:S2D ∧ ret20 top quintile | interaction must also be < 0 |
| H3 | wyc_phase:MKDN ∧ ret20 top quintile | interaction must also be < 0 |
| H4 | bar_gap_range:G3-N | |
| H5 | PHYS:W:DIST-TR ∧ ATR bottom quintile | junk-heavy on 2004-22; J0 condition decides |

k = 5, α = 0.01 one-sided, side = veto.

**First test.** STOP a hypothesis if its HOLDOUT day-mean A ≥ 0 or it has < 200 fire days.

**Bar.** SUPPORTED veto: day-mean ≤ −0.5 pp, block-bootstrap upper bound < 0 (α 0.01), ≥ 3/4 years negative, J0-only < 0,
≥ 2 bands negative, interaction < 0 (H2/H3/H5), ≥ 200 days. WEAK: ≤ −0.3 and day-cluster upper bound < 0. Else NULL.

**Descriptive.** 2004-26 year table, A_idio, median / win %, overlap, Brain-candidate hit share and their A, composition.
