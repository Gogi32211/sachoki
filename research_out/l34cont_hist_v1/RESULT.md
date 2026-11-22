# L34CONT_HIST_V1 — first-test STOP (data path) — seal 4573fdba7af898c0

**(a) data path FAILED the sealed 0.90 rule:** hist fires 2004-21 1,472 (161 unmapped to the lake frame), recompute from the studio hist
DB 1,634; hist reproduced by the recompute 0.919, recompute present in the hist fires **0.828 < 0.90** → STOP. Per the seal the verdict
is "NULL (first-test STOP: data path)" — not a measured verdict. Likely cause: the hist producer's extra eligibility (warm-up / series
rules) vs the plain recompute; not investigated further here.

Descriptive only (both event sources, cell day × band × ATR-q × ret60-q, full universe):

| H1 vs all bars | MINE | VERIFY | POOLED 2004-21 | block bound | years | median |
|---|---|---|---|---|---|---|
| official hist fires | +1.21 | +0.04 | +0.44 | −0.34 | 9/18 | −1.01 |
| studio recompute | +0.92 | +0.17 | +0.46 | −0.35 | 8/18 | −1.07 |
| +RS hist fires | +0.56 | +0.39 | +0.49 | −0.56 | 11/18 | −0.63 |
| live board 🏆L34C 2022-26 | — | — | +0.30 (HOLDOUT) | −1.28 | 3/5 | −2.47 |

Raw Book60 pooled +1.57 (median +0.81) vs market-excess +0.41 — the July "+2.60" was raw on 2021-26. Both event sources miss the
v2 bar (≥ +0.5, block bound > 0, ≥ 12/18 years) by every gate except MINE. In zone POOLED −0.01 (VERIFY −1.11), out of zone +0.67;
ACC zones −4.7 (n 25). $21-89 POOLED +0.36 (VERIFY −0.13).
Decision (spec): the H1 audit is a STOP, not a measured NULL, but both sources say the same → the user decides whether to demote
🏆L34C / l34cont from Brain 'core' to report-only and lower V4 x_edge_l34cont (5). Nothing changed.
