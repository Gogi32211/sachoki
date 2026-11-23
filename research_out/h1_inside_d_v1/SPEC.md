# H1_INSIDE_D_V1 — sealed 2026-11-23 (Protocol v3)

**Question.** Inside a live daily 🏛 TR box built after a fall (tr_dir DOWN), in Wyckoff phase C or D, does the 1H structure
mark better days than the same boxes' C/D days without it? Claimed side: +.

**Origin.** AMD Feb–Apr 2026. Daily box 190.72–219.65, D phase from 03-25. On 1H the breakout first failed (03-25/26). A 1H SC on
03-30 printed its low at 192.87, above the daily floor. Five 1H UT(B) followed on 04-02. SOS came on 04-08. 2022-26 is the HOLDOUT
and is descriptive only, because the idea comes from a 2026 case.

**Data.**
- Daily: Book21 (2004-01-02 .. 2026-11-20), with `backend/tr_range.compute` run per chain.
- 1H, 2004-21: `hist_1d/intraday/1h/<series>.parquet`.
- 1H, 2022-26: `massive/bars_from_1m/1h/<sym>.parquet`. This is the 1m-store symbols only (survivor-leaning) and needs 60 1H days of warm-up.
- `tr_range.compute` also runs per 1H series. Everything is causal.

**Features** (day t, the 10 1H days ending on t; these must match Book21 sessions t-9..t):
- `sc10`: a 1H SC event in those 10 days.
- `sc_low_s`: the min 1H low from the last SC through day t, rescaled to the daily basis by close(t) / the last 1H close.
- `utb10`: the number of 1H UT(B) events in a 1H DOWN box.

**Hypotheses** (k = 3, α = 0.0167 one-sided).

| | Rule |
|---|---|
| H1 | `sc10` and `sc_low_s` > daily `tr_lo` (a 1H higher low above the daily floor) |
| H2 | `utb10` ≥ 2 (the 1H ceiling was pushed up) |
| H3 | H1 and H2 (the AMD fingerprint) |

**Base.** Known candidate days where the hypothesis is false.

**Measure.** M = Book60 raw % minus the same-day mean of all eligible bars. The test statistic is Δ = M(arm) − M(base).

**First test.** For each hypothesis, a MINE (2004-12) Δ < +0.19 is a STOP, and the STOP is final.

**Bar.** Pooled over MINE and VERIFY (2004-21).
- **SUPPORTED** needs all of:
  - Δ ≥ +0.19;
  - joint block bound > 0 at α;
  - MINE and VERIFY both > 0;
  - ≥ 12 of 18 years > 0;
  - max year share ≤ 0.25;
  - ≥ 200 days and ≥ 100 tickers.
- **WEAK:** Δ ≥ +0.095 and the iid-day bound > 0.
- Otherwise **NULL**.

**Seen before the seal.** All of these are in `spec.json` → `honesty`:
- the AMD case;
- P89 × daily TR phase (descriptive, ≈ 0);
- the TR_SPRING_V1 null;
- STATE_LEVEL_FAIR_V1;
- feature shares only (H1 ≈ 34 %, H2 ≈ 20 %, H3 ≈ 12 %).

**Action.** Nothing changes in the live system.
- SUPPORTED: propose a chip and a forward seal.
- NULL: TR stays display-only.
