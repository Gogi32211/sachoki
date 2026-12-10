# WASHOUT_DAY_V1 — mass-Edge-fire days: stocks or market? (sealed, Protocol v3)

## Data contract
- **Fires:** contra_setup_v1 fires_book21 — 76 setups, 2004-01-02 … 2021-09-30, causal, Book21 match 1.0.
  - Prod fires (setup_cold_rank_v1 pairs_prod) are an edge_replay re-run, not point-in-time, so they are descriptive only.
- **SPY:**
  - hist DB 2003-09-10 … 2021-12-31, one close per day;
  - app DB (universe 'index', read-only) from 2021-07-26;
  - the overlap is compared in test.out;
  - price only on both sides.
- **BUSY day:** the count of distinct liquid stocks (close ≥ 8, $vol ≥ 3 M) with an Edge fire ≥ p90 of the previous 250 days.
  - Known at the close. Entry is the next open.
- **Basket:** Book21.ok fire stocks.
  - A series that ends before t+20 exits at its last close, so delistings are not dropped (no survivor bias).
  - Seam guard: one-day |log close step| > 0.35 on t−20 … t+21.

## Hypotheses (k = 2, α = 0.025 each, one-sided)
- **H1:** BUSY-day fire basket (equal weight, next open → close t+20) − SPY over the same span.
- **H2:** mean M of BUSY-day fires − mean M of ordinary-day fires.
  - M = h20 − the same-day mean of all Book21.ok bars.
- **First test:** each H with MINE 2005-12 < +0.19 stops. If both stop, the study stops.
- **SUPPORTED (VERIFY 2013-21):** mean ≥ +0.19, block bound > 0, ≥ 100 BUSY days, ≥ 2/3 of years with the sign.
- **WEAK:** ≥ +0.095 and the iid day bound > 0.

## Controls / descriptive
- Same-day equal-weight all-stock and liquid-500 baskets minus SPY.
- SPY 20-day-drawdown decile-matched non-BUSY days.
- Ordinary-day basket minus SPY.
- Composition (band / ATR%) and Book exit.
- Account sketch: SPY + a 10 % tranche per BUSY day for 20 sessions, cap 100 %, vs SPY and VOLTGT_SPY.
- PROD 2022-26.
