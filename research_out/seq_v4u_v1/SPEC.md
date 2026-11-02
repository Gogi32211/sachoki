# SEQ_V4U_V1 — do 2- and 3-bar orders of the unique V4 signals predict a rise or a fall? (sealed 2026-11-02, k = 2)

**Signals.** The V4 catalogue keys from `data/v4_signals.parquet`, 2021-05..2026-10.
- Twins are folded to one key (`v4UniqueMap.json`).
- Only EVENT keys are used: those that fire on ≤ 20 % of bars (445 keys, about 17 per bar). States such as close > EMA20
  would otherwise create sequences that are nothing but the state persisting.

**Sequences**, on consecutive bars of one ticker (the prefix bar is at most 7 calendar days earlier):
- **S2:** A at t-1 → B at t.
- **S3:** A at t-2 → B at t-1 → C at t.

**Outcome.** Book21 A2: the 60-bar Book exit from the next open, minus the same date × price band × ATR quintile.

**Statistic.** delta = the sequence's mean A2 minus the mean A2 of its LAST key alone, in the same window. This is what the
order adds. Sums come from sparse products.

**Windows** (purged): MINE 2021-07..2023-12, VERIFY 2024-01..2026-07. Eligible: n ≥ 300 in MINE and ≥ 100 in VERIFY.

**First test**, per family and pooled. Select the top 1 % (UP) and the bottom 1 % (DN) by MINE delta. Their mean VERIFY delta
must beat 2,000 random selections of the same size: above p95 for UP, below p5 for DN. Otherwise that side is MINING_NULL and
stops.

**Per sequence**, only on a side that passed:
- VERIFY delta ≥ +0.5 pp (UP) or ≤ −0.5 pp (DN);
- a day-clustered bound beyond 0 at α = 0.05 / (2 × number selected);
- MINE and VERIFY of the same sign.

The best possible label is FORWARD_CANDIDATE, because the keys exist only from 2021.

**Descriptive.** The rank IC between MINE and VERIFY deltas, price bands, the keys that recur in the selected sets, and counts.

**Prior.** Every earlier sequence study was MINING_NULL on its specific keys. SEQ_TARGET_MINE_V1: top-1 % +2.30 → −0.02.
SEQ_HIST_V1 found 0/244 keys over 20 years.
