# V4_HIST20_V1 — V4 on the 20 years it never saw (sealed 2026-11-28, Protocol v3)

**Question.** On 2004-2021, years never used to build or weight V4, does a high V4 beat the same-day market, and does a negative V4 lag it?

**Hypotheses** (k = 3, α = 0.0167 one-sided)
- H1: V4 ≥ 60, claimed side +.
- H2: V4 ≥ 90, claimed side +.
- H3: V4 < 0, claimed side − (veto).

**Measure**
- h20 = close[t+20] / open[t+1] − 1.
- M = h20 minus the same-day mean of liquid-500 rows that are not in the arm.
- Descriptive: A2 (matched on band × ATR quintile), Book60, h5 and h10.

**Universe.** The point-in-time liquid-500, by close × average 20-day volume. All liquid rows are a robustness check.

**Windows**
- MINE 2004-12 and VERIFY 2013-21, purged (the whole horizon must end inside the window).
- HOLDOUT 2022-26 is descriptive only, because the weights were set on 2021-26.

**First test.** MINE side × M < +0.19 means STOP, and the STOP is final for that hypothesis.

**Bar**
- SUPPORTED needs all of the following:
  - pooled M ≥ +0.19;
  - block bound beyond 0 at α;
  - VERIFY on the claimed side;
  - at least 200 days and at least 100 tickers.
- WEAK: pooled M ≥ +0.095 and the day-cluster bound beyond 0.
- Eras are reported, never required.

**Controls**
- Edge: uf_edge_any inside and outside the arm.
- Placebo: 20 weight permutations, with a share-matched arm.
- ATR-matched A2.
- Leave-out: drop the ▽△ anatomy keys and the turn-echo keys.

**Descriptive.** The band table and `>45` (the app's green), daily rank IC, price bands, removal of the top-20 tickers, and HOLDOUT.

**Honesty.** See `spec.json`. The thresholds were approved on numbers from the OLD 09-24 map, and the app's green is > 45 (added as a descriptive row). The hist V4 lacks mtf_conf, PT STRONG and 📶.

**Action.** Nothing changes in V4, the Brain or the chart.
