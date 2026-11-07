# FURIE_ALIGN4_V1 — sealed 2026-11-07 (Protocol v2.1)

**Question.** The user (2026-11-07, screenshot of the 〰 FURIE ×4 row) asked about the bar where all four arrows turn ↑↑↑↑ for the first time.
FURIE_X4_V1 measured the *state* only (any ↑↑↑↑ bar: −0.17 / −0.15 / −0.00). This study measures the *transition*, which has not been tested before.

**Data.** `../furie_u64_v1/data/u64.parquet` holds causal end slopes s12/s32/s64/s128 and contains no outcomes. Arrow ↑ means s ≥ +0.05.

**Hypotheses (k = 2, α = 0.05/2 one-sided, booster +).**

| | arm |
|---|---|
| H1 TR | first ↑↑↑↑ bar (the previous bar was not ↑↑↑↑), with a 20-bar cooldown |
| H2 TURN64 | TR where the 64-bar slope was ≤ −0.05 on at least one of the 10 prior bars. This is the visible completion of the long U-turn: in FURIE_U64_V1, "turned within 10 bars" scored +0.8, but that was only known in hindsight. |

**Base.**
- A2: the excess over a matched set by date × price band × ATR quintile.
- TA (trend control): A2 minus the same-date mean of other bars that have a rising 128-bar curve.

**First test.** A hypothesis STOPs if MINE A2 < +0.25 or MINE TA < 0.

**Bar.**
- verdict_v2: ≥ +0.5, block bound, MINE and VERIFY > 0, ≥ 12/18 years, ≥ 200 days, ≥ 100 tickers.
- Plus the trend condition: pooled TA ≥ +0.25, with MINE and VERIFY TA > 0.
- Otherwise the verdict is TREND_ONLY.
- HOLDOUT 2022-26 is descriptive. AMD, CAR and NVCT are excluded.

**Dynamics (descriptive; standard from 2026-11-07).**
- State vs transition vs development:
  - moment over stale (↑↑↑↑ held ≥ 5 bars, same date);
  - the source state (the previous bar's arrows);
  - delayed entry at k = 1/2/3/5 bars while ↑↑↑↑ holds, vs events that lost it;
  - run length.
- By year and by SPY regime are required.
