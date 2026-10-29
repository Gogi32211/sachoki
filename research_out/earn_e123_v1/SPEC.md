# EARN_E123_V1 — earnings reaction edges E1 / E2 / E3 · SEALED 2026-10-29

Approved by the user 2026-10-29 ("ki, daamtkice da daiwye") and committed before any outcome is computed: no A2, return or
hit of any earnings event has been read. Cut points are frozen later on MINE event *variables* only (AR, SUE), never outcomes.
α per test = 0.05 / 5 = 0.01 one-sided.

Windows approved by the user 2026-10-29 ("ki, daamtkice"): SUE exists only from ~2012 (XBRL phase-in + 8 quarters), so
**MINE 2013-01-02 … 2018-12-31 · VERIFY 2019-01-02 … 2023-12-29 · HOLDOUT 2024-01-02 … 2026-10-28 (descriptive, read once).**
Purged assignment (Protocol v2 `in_window`): an event belongs to a window only if its whole 60-bar horizon ends inside it.
This replaces the MINE 2004-12 / VERIFY 2013-20 windows of INTERACTION_FAMILY_PREREG.json for every E-edge (amendment noted there).

## Stage 1 — frame (no outcomes)
- `bars_hist_2026.parquet` = research_out/hist_1d_v1/build.py re-run over grouped daily 2003-09 … 2026-10-28, with the same rules (CS/ADRC types incl. the 2022-26 snapshots, a new series after a gap > 10 sessions, Wilder ATR/RSI, avg_vol_20d). It is survivorship-free in 2022-26: all traded common stocks, not the prod universe.
- The new file is written beside the old one. `bars_hist.parquet` is never overwritten.
- Check before use: ≤ 2021 OHLC equal to bars_hist.parquet on ≥ 99.5 % of rows, else STOP.
- Book2 is run on this frame with first = 2013-01-02 and last = 2026-10-28. Everything else is unchanged:
  - entry at open[R+1] + 15 bp, 15 % stop, trail clip(12 × ATR%, 15, 60) %, 60 bars;
  - liquidity: close ≥ 8 and $-vol ≥ 3 M;
  - A2 = excess vs the full matched opportunity set (date × price band × ATR quintile).
- Events: earn_timing.parquet, class HIGH, primary only, mapped to their series. R = reaction_session. MEDIUM (R = the window end) is a robustness sample, descriptive only.

## Variables (all known at the close of the stated bar)
- `AR` = reaction-day excess return in ATR units: (close_R / close_{R−1} − 1 − SPY's same-day return) / ATR%_{R−1}.
- `SUE` = earn_sue.parquet (primary rows). Within-filing seasonal surprise ÷ sd of the previous 8 quarters.
- `held` = close_{R+1} ≥ (high_R + low_R) / 2.
- Cut points are frozen ONCE, on MINE events, before any outcome is read: AR p90 (E1); SUE p80 and p20 (E3).

## Hypotheses (each long-only Book2 A2; claimed side stated)
| id | event / entry | estimand | side |
|---|---|---|---|
| **E1** reaction drift | AR ≥ MINE-p90, entry open R+1 | mean A2 | + |
| **E1s** earnings-specific | E1 minus a "same-size shock without a report": non-earnings bars with AR ≥ the same cut and ≥ 20 sessions from any earnings event of that series, entry next open | mean A2(E1) − mean A2(shock) | + |
| **E2** holding | within E1: held vs not held at R+1's close, entry open R+2 | mean A2(held) − mean A2(not held) | + |
| **E3a** unpriced good news | SUE ≥ MINE-p80 and AR ≤ 0, entry open R+1 | mean A2 | + |
| **E3b** ignored bad news | SUE ≤ MINE-p20 and AR ≥ 0, entry open R+1 | mean A2 (veto-type: does it lag?) | − |

k = 5. α = 0.05 / 5 one-sided per test. The global ledger is cited, and the study's own k is the minimum.

## Verdict (Protocol v2, years rule scaled to the 11-year MINE+VERIFY span)
- **SUPPORTED** needs all of the following:
  - side × mean ≥ 0.5 pp;
  - block bound (stationary, mean block 20 days) beyond 0 at α;
  - ≥ 8 of 11 years with the claimed sign;
  - MINE sign = claimed side;
  - ≥ 200 event days and ≥ 100 tickers;
  - no year > 25 % of the summed yearly edge.
- **WEAK** = side × mean ≥ 0.3 and the day-cluster bound beyond 0.
- **NULL** = anything else.
- Contrasts (E1s, E2) use the same rules on the paired difference: block bootstrap over event days, both arms resampled by day.
- Reported, never deciding:
  - price band ($8-21 / 21-89 / ≥ 89);
  - median and worst year, worst 3-year block;
  - MEDIUM-class robustness;
  - HOLDOUT 2024-26, read once.

## Consequences
- A SUPPORTED edge then enters INTERACTION_FAMILY_PREREG (state × edge, k = 16 per edge).
- Any Brain / UI use is the user's decision.
- Nothing is wired before that.
