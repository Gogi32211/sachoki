# CONF_HIST_V1 — RESULT · 0/3 (deciding first test STOP)

Sealed 19b506e.
- Build: build.py over the stitched DB, 23.29 M bars in 3.4 min; non-zero 14 %.
- Parity: 127/127 active 2026 bars on 5 tickers equal the live /api/bar_signals conf (PARITY.json).
- Test (test.py): 21.7 M frame bars with CONF (shape-ok 93 %).

**Distribution.** CONF = 0 on 89 % of eligible bars in every era. ≤ −17 on 1.1-1.3 %, ≥ 10 on 1.1-1.3 %.

**First test (MINE): STOP.** Bottom tail − all bars = **+0.41** (the wrong sign for a veto); top tail − all = +0.18.

| test | n M∪V | Δ vs all bars | MINE / VERIFY / **HOLDOUT (in-sample era)** | bound | years claimed side | verdict |
|---|---|---|---|---|---|---|
| H1 veto CONF ≤ −17 | 127,594 | −0.05 | **+0.41** / −0.37 / **−4.51** | +0.42 | 5/18 | NULL |
| H2 booster CONF ≥ 10 | 124,576 | +0.05 | +0.18 / −0.05 / **+0.98** | −0.24 | 9/18 | NULL |
| H3 ranking | — | top − bottom bin: MINE −0.18, VERIFY +0.06, HOLDOUT +1.56 | — | −0.20 | — | NULL (degenerate: 89 % zeros leave a single cut at 0) |

**Descriptive.**
- The 2022-26 HOLDOUT is the era the cells were chosen on, and there CONF works strongly: bottom −4.51, top +0.98. On 2004-21 it is ≈ 0, and the bottom tail is even positive in 2004-12.
- This is the signature of in-sample selection: 798 cells chosen from 29,161 pairs on 2021-26.
- Bottom tail by price band (M∪V): $8-21 +0.62 · $21-89 −0.30 · ≥ $89 −0.51. Not consistent.
- Edge-book fires 2004-21:
  - Only 0.7 % would be vetoed (core book 0.16 %).
  - Vetoed − kept: MINE +0.14 / VERIFY −0.68 (all setups); core MINE +0.44 / VERIFY −0.19.
  - The veto would not have helped the book.

**Reading.**
- CONF is an in-sample artefact of the 2021-26 all-vs-all mining. Neither tail carries information out of sample, and the earlier CONF_OOS_V1 "bottom tail holds" was inside the same regime.
- It belongs with Combo Lab (504 passes = artefact) and the sequence-mining nulls.
- Flag for the user (nothing changed): the CONF row, the Ultra CONF column and conf_n in ensembles present it as validated. Its tooltip and status should say "2021-26 in-sample only".
