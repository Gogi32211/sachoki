# ROW_SCORE_FWD_V1 — sealed forward read of the 🎚 row score (2026-11-30)

**Question.** Does the 🎚 row score still separate the top same-day decile from the bottom one on data it has never seen?
The score is ROW_SCORE3 with the live v3 points. The points were frozen from 2004-21. The 2022-26 window was seen, because
v1, v2 and v3 were chosen after that check. The forward window is therefore the first unseen data.

**Frozen inputs.** `read.py` refuses to run if either hash differs:

| Input | Path | Hash |
|---|---|---|
| Points | `research_out/row_score3/frozen_points.json` | sha256 `780d9b955008b173…` |
| Scorer | `backend/analytics/n61_rowscore.py` | git blob `a656a752…` |

Both are at commit dc1f57bb. If the scorer needs to change, that is a new forward study.

**Data.**
- Scores come from `data/row_score.parquet`, rebuilt nightly from bar-close marks with the frozen points.
- Prices come from the Book21 frame (`analytics_lake/bars_1d.parquet`).
- Universe: the scored liquid bars (close ≥ 8, close × avg_vol_20d ≥ $3M, atr finite).
- There is no per-night snapshot. Scores are recomputed at read time, and this is disclosed in the result.

**Outcomes.** All three are raw %, with entry at open t+1 plus 15 bp and every exit minus 15 bp:
- **A:** exit at close t+20.
- **B:** −8 % stop, otherwise close t+20.
- **C:** +10 % target / −7 % stop, otherwise close t+20.

`sim()` is copied verbatim from `row_score3/check_any.py`.

**Windows.**
- Signal days: 2026-12-01 to 2027-11-30.
- Interim read on or after 2027-07-01. It is descriptive only and changes nothing.
- Final read: once, on or after 2028-01-03, when every signal's horizon has matured.

**Measure.**
1. Take each signal day with at least 100 scored bars that have a matured outcome.
2. Split each score into equal-size deciles. Ties are broken by jitter, seed 20261124.
3. Day delta = mean of the top decile minus mean of the bottom decile, using that score's own exit.
4. Pooled delta = mean of the day deltas.

**Tests (k = 3, α = 0.05/3 one-sided).**
- H_A (main): score A with exit A.
- H_B: score B with exit B.
- H_C: score C with exit C.

The bound is a stationary block bootstrap of the day-delta series: mean block 20 days, 5000 draws.

**Bar (per hypothesis).**
- **SUPPORTED:** delta ≥ +0.5 pp, block bound > 0, at least 8 of the 12 months positive, and at least 200 signal days.
- **WEAK:** delta > 0 and block bound > 0.
- **NULL:** anything else.

**Decision.**
- H_A SUPPORTED: write a Brain proposal for the user's ✅. Nothing changes automatically.
- H_A NULL: 🎚 stays display only.

**Descriptive only.** These are reported but do not decide the verdict:
- decile curve and win %
- medians
- results by month
- price bands
- factor-free version (deciles inside day × band × ATR-quintile cells)
- year-pooled deciles, comparable to the history
- days, tickers, and bars per decile

**History, seen.** 2022-26 year-pooled deciles:

| Score | 2022-26 pooled | 2004-21 in-sample |
|---|---|---|
| A | +2.31 (years 2.41 / 1.25 / 2.57 / 2.05 / 3.30) | +1.06 |
| B | +0.90 | +0.85 |
| C | +0.65 | +0.57 |

Dry run of this `read.py` on the seen window 2025-01-02 to 2025-10-31 (same-day deciles, 209 days):

| Score | Delta | Block bound | Months positive |
|---|---|---|---|
| A | +1.49 | +0.91 | 10/10 |
| B | −0.04 | | |
| C | +0.01 | | |

B and C are weak on recent data.

## Amendment 1 — early decisive look (sealed 2026-12-05, `AMEND_1.json`)

**User:** "2 weli lodini cota azrs moklebuli mechveneba" → proposal → "ki, daamate".

**Why it is clean.** It was made before any forward outcome existed. The first signal day is 2026-12-01, and its 20-bar exit matures
about 2026-12-30. `read.py` has not been run on any forward day. `spec.json` and its seal `8848ee3034160b8a` are unchanged. The
amendment has its own seal (sha256 of `AMEND_1.json`), which `read.py` asserts with `--amend <seal16>`.

**Two looks instead of one.** Every bound at both looks uses α = 0.05 / 3 / 2 = 0.0083 one-sided (Bonferroni over the two looks).

| Look | Opens | Signal days | Rule | Output |
|---|---|---|---|---|
| **Early** (`--early`) | 2027-07-01 | 2026-12-01 .. 2027-05-31 | SUPPORTED iff all of: Δ ≥ +0.5 pp, block bound > 0, ≥ 4/6 months positive, ≥ 120 days. Otherwise CONTINUE: there is no early NULL and no futility stop. Refuses unless every exit has matured. | `EARLY.json` |
| **Final** (default) | 2028-01-03 | 2026-12-01 .. 2027-11-30 | Anything SUPPORTED early stays SUPPORTED. The rest use the original bar at α 0.0083. | `RESULT.json` |

The old descriptive interim read on 2027-07-01 is superseded by the early look. Everything else is unchanged: the frozen points
and scorer, data, outcomes, measure, k = 3, the hypotheses, and the decision. An H_A SUPPORTED result leads to a Brain proposal
for the user's ✅. It notes that A_EDGE_V1 (descriptive) found that A adds nothing inside EDGE fires.

**Power, from already-seen data.** The window is 2022-01..2026-10, using score A with exit A and the same measure. The pooled
2022-26 effect is +1.44.
- **6-month windows at α 0.0083:** 94 % pass at the full effect and 21 % at half. The only full-effect fail started in 2023-11 (+0.44, bound −0.11).
- **12 months at α 0.0083:** 100 % / 49 %. The original single look at α 0.0167 gave 100 % / 64 %.
- **Trade-off:** if the effect holds, the answer arrives at month 7 instead of 13. If it halves, the overall chance of SUPPORTED falls from about 0.64 to about 0.5.

**Code check on seen days** (`DRY_2025-01-02_2025-06-30.json`, no verdict meaning):
- A: Δ +1.28, bound +0.65, 6/6 months, 122 days → the early rule says SUPPORTED.
- B: −0.03 → CONTINUE.
- C: +0.19 → CONTINUE.

**Refusal paths tested:**
- `--amend` is missing.
- The amendment seal is wrong.
- `--early` is run before 2027-07-01.
