# TURN_BAR_CV_FWD_V1 — forward seal (2026-11-10)

**Question.** A turn bar is a bar where both 🤝 sides are in their top 20 % of surprise at once: ▽ bottom-side agreement and △ strength-side agreement. Does it earn more (Book60 market-excess, entry next open)? Side +.

**Hypotheses** (k = 2, α = 0.025):
- **H1:** turn bar − ▽-only bar on the same day.
- **H2:** turn bar − all of that day's panel bars.

**Frozen inputs:**
- panel: 311 tickers (`panel.json`);
- 🤝 code: `convergence_frozen.py`;
- 🤝 map: `convergence_map_frozen.json`.

At read time, bar_signals are re-fetched for every ticker and 🤝 is recomputed with the frozen code and map.

**Windows.**
- Fires: 2026-11-11 to 2027-11-10.
- Interim (descriptive) on or after 2027-05-11.
- Final on or after 2028-02-08.

The dry run on 2023-11..2026-08 is a pipeline check only. It is in-sample: the map was built on these bars.

**Why forward-only.** Many voter rows (⭐ S, SEQ/ENS, CONF, LS, EDGEP, TR, FURIE) exist only since 2021, so no 20-year test is possible.

**Bar.** CONFIRMED needs all of:
- Δ ≥ +0.19;
- block bound > 0;
- ≥ 150 paired days;
- ≥ 100 tickers in the turn-bar arm.

Else NOT_CONFIRMED.

**Action.** If CONFIRMED, the tooltip may say so and a Brain proposal goes to the user. The user decides.
