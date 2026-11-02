# V4U_V1 — does V4 without repeated votes order bars better than V4? (sealed 2026-11-02, k = 3)

**Scores** (scores.py, the app's own arithmetic; app = Python 299/299 on AMD), from the same fired keys and weights:
- **V4:** every fired key's weight, summed.
- **V4-U (u100):**
  - twins (Jaccard ≥ 0.98) vote once;
  - a broad key nested ≥ 98 % around a narrower fired key does not vote.
- **UF:** V4-U's surviving keys, one vote per co-occurrence family.

**Outcome.** Book21 A2: the 60-bar Book exit, in excess of the same date × price band × ATR quintile. Frame 2021-07..2026-10,
because the V4 keys exist only from 2021-05.

**Windows** (purged): A 2021-07..2023-12, B 2024-01..2026-07.

**Statistics, per day** (days with ≥ 30 eligible bars):
- the Spearman IC of each score with A2;
- the mean A2 of the top decile of each score (score ≥ that day's 90th percentile, ties included).

**First test.** In window A, ΔIC(u100 − v4) < +0.005 stops H1 and H3. ΔIC(uf − v4) < +0.005 stops H2.

**Hypotheses** (α 0.05/3, one-sided; block bootstrap over the day series, mean block 20; day bootstrap beside it):
- **H1:** ΔIC(u100 − v4) > 0.
- **H2:** ΔIC(uf − v4) > 0.
- **H3:** top-decile A2(u100) − top-decile A2(v4) > 0 pp.

**Bar**
- **FORWARD_CANDIDATE:**
  - H1/H2: ΔIC ≥ +0.01, block bound > 0, and positive in A and in B.
  - H3: ≥ +0.25 pp, block bound > 0, and positive in A and in B.

  There is no 20-year history, so this is the best label possible.
- **NO_WORSE:** the day-bootstrap lower bound is above −0.005 IC (or −0.25 pp). Removing the repeats costs nothing measurable.
- **Otherwise:** NULL / WORSE.

**Descriptive**
- each score's own IC per window and per year (does V4 rank at all?)
- price bands
- each score's top decile vs the day mean
- the share of days on which the difference is positive
