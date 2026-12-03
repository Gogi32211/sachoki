# BASE_RETEST_HIST_V1 — sealed 2026-12-03 (Protocol v3, k = 3)

**Question.** Among the first and second retests of a Bases accumulation base 2013-21, three things:
- Does the **quality retest** beat the other retests? Quality = CONSO on the retest bar ∧ price < $89 ∧ EMA200 rising ∧ prior 20-day return ≤ 9.5 %.
- Is the **bad retest** a veto? Bad = no CONSO ∨ price ≥ $89 ∨ EMA200 not rising.
- Is entering at the **first retest** better than entering at the **break bar** of the same base?

**Why VERIFY decides.** All conditions were picked on MINE 2004-12 (`research_out/base_retest_v1`: ATLAS.json, COMBO_MINE.json). The MINE record is:
- all retests −0.05;
- quality set +0.60;
- no CONSO −1.39, ≥ $89 −2.32, EMA200 not rising −1.36;
- same families: retest −0.21 vs break −0.46.

The prior family is NULL (SHELF_BREAK_V1, SPIKE_RETEST_V1, ZONE_BREAK_FEATURES).

**Data.**
- Book21 stitched frame; entry next open + 15 bp; Book exit.
- Events: `base_retest_v1/data/events.parquet`, sha16 5771777102955c4e, contract PASS.
- CONSO from the Analytics lake on the retest bar.

**Universe.** L1000 on the event day, no seam, no right edge, Book21-ok, purged windows. Primary events only:
- the first break of each family and its retests;
- L and S duplicates counted once.

**Tests (VERIFY 2013-21 decides, α = 0.05 / 3).**

| | Arm | Measured as | Side |
|---|---|---|---|
| H1 | quality retests | M2 minus the same-day mean M2 of the other retests | + |
| H2 | bad retests | M2 minus the same-day mean M2 of the non-bad retests | − (veto) |
| H3 | same family | M2(retest 1) − M2(break), dated on the retest day | + |

**First test.** If H1 VERIFY < +0.19, STOP: all NULL, numbers still reported.

**Bar.** verdict_v3: ≥ +0.19 on the claimed side, block bound beyond 0, ≥ 200 days and ≥ 100 tickers → SUPPORTED. HOLDOUT 2022-26 and the eras are reported.

**After.**
- Pass: a forward seal, and a Bases chip "🔁 retest ✓ / ✕" after the user's ✅.
- Fail: the vetoes stay display-only.
