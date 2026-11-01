# RANK_POOL_V1 — sealed spec (2026-11-01, user "ki, daamtkice da daiwye")

Live fact (day_trace 2026-11-01): 342 fired → 319 passed the gates → 2 got a slot. Who is bought is decided by the ORDER.
Live order today: core tier → registry setup median → ⚖️ ev_n (PHASE2_HIST_V1: the setup median ranks setups at ρ −0.15).

## Pool (one per day)
Candidate = (ticker, day) where at least one registry long setup (registry.live_edges, mapped via edge_replay.SETUPS, as
PHASE2_HIST_V1 run_a) fired — edge_hist_v1 + v2 fires, 2004-01-02 .. 2021-09-30 (the fires end there → no independent
HOLDOUT; the live day_trace is the forward check). Per candidate the spine's pick: the fired setup with the highest registry
median (core breaks ties). Gates are NOT re-applied (live pass rate 94 %; the pool ≈ the fires). Days with ≥ 10 candidates.
Outcome: Protocol v2.1 Book21 A2 at the fire bar (entry next open, trail_v2), purged windows MINE 2004-01-02..2012-12-31,
VERIFY 2013-01-02..2021-09-30.

## Features (known at the fire bar's close)
- a  CURRENT — lexicographic (core, setup median, ev_n) → rank
- b  EV — ⚖️ ev_n (hist_data/evidence.parquet)
- c  RS — close/SPY ÷ EWM200(close/SPY) − 1
- d  PRICE — log close (Fibonacci price-zone law)
- e  CLEAN — −(count of negative gate flags: sub200, no_vol_event, vol_extreme, pinned, not_conso, rs_broken, t1_nb) from phase2_hist_v1/gates_hist.parquet
- f  COMBO — mean of the daily z-scores of b..e that pass T0, each signed by its MINE IC; fixed on MINE

## T0 — deciding first test (MINE)
Daily Spearman IC (feature vs A2) inside each pool. A feature is usable if |mean IC| ≥ 0.03 and ≥ 7 of 9 MINE years
have the same sign. **STOP if none of b..e is usable** (then ordering inside the pool is noise). CURRENT is reported either way.

## Main (k = 6, α = 0.05/6, judged on MINE ∪ VERIFY)
For each ranker a..f: top-K mean A2 minus the same day's pool mean (K = 2, 5, 10), day-equal weight.
Primary = K 5. Placebo: 500 random-K draws per day → mean excess distribution (p95).
**SUPPORTED:** top-5 excess ≥ +0.5, day-block bound > 0, MINE > 0 and VERIFY > 0, ≥ 12/18 years > 0, max year share ≤ 0.25,
K 2 and K 10 same sign, and above the placebo p95. **BETTER THAN CURRENT** (b..f): paired daily top-5 difference vs CURRENT
≥ +0.3 with block bound > 0. WEAK: excess ≥ +0.3 and day bound > 0. Else NULL. Price bands reported; nothing changes in the
Brain without the user's yes.
