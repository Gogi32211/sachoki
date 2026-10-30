# SEQ14_ZT1011_V1 — Z11 / Z10 / T10 / T11 in a 14-bar window · SEALED 2026-10-30

User 2026-10-30: "me isev Z11, Z10, T10, T11 seqvensebs davubrundebodi. avigot 14 bariani seqvensi da davakvirdet am signalebis monacvleobas an ganmeorebas da ra xdeba shemdeg" → plan approved "ki". Committed before any outcome.

Prior:
- Exact TZ sequence mining is MINING_NULL five times (SEQ_TARGET_MINE, SEQ_GROUPS, SEQ_LONG, EDGE_SEQ_COND, SEQ_HIST).
- T11 never follows a Z bar.
- These four codes are "gap against the close" candles. In engine groups: T10 = buyer pause, T11 = buyer fade, Z10 = seller pause, Z11 = seller absorption.

**Data.** Stitched 1D DB: hist ≤ 2021 + production ≥ 2022, universe ≠ index, one row per (ticker, date). Fields: code (t_sig / z_sig), rsi_14, swing_type_3, vol_bucket, l_sig, OHLC.

**Window features** of bar t, over the 14 DB rows t−13..t of the same ticker:
- Q = the bars whose code ∈ {Z11, Z10, T10, T11}.
- n4 = |Q|.
- rep = the largest count of a single one of the four codes.
- sw = the number of side switches (Z ↔ T) in the time-ordered list of Q.

**Stage A — description, no outcome.** On liquid bars (close ≥ 8 and close × avg_vol_20d ≥ 3 M):
- the distributions of n4, rep and sw;
- the top-30 reduced orderings (only the Q codes, in order) on windows with n4 ≥ 3;
- per RSI zone (< 30 / 30-50 / 50-70 / ≥ 70) and per era (2004-12 / 2013-21 / 2022-26).

**Stage B — what follows** (k = 3, two-sided, α = 0.05/6 per side).
- Conditions:
  - H1: n4 ≥ 4 (density).
  - H2: rep ≥ 3 (repetition).
  - H3: sw ≥ 3 (alternation).
- Event = onset: the condition is true at t, false at t−1 (same ticker), and there is no earlier event of the same hypothesis within the previous 14 rows of that ticker.
- Bar t is joined to the Book2 frame (bars_hist_2026) on (ticker, date) with the shape check (c/o and h/l within 1e-3), and must be Book2-eligible. The entry is the next open (Book2 trail_v2).
- Control: every eligible bar with n4 ≤ 1.
- x = A2(event) − mean A2 of control bars in the same window (MINE / VERIFY / HOLDOUT) and the same RSI zone at t. A2 already removes date × price band × ATR quintile.
- Windows (purged in_window): MINE 2004-01-02..2012-12-31 · VERIFY 2013-01-02..2021-12-31 · HOLDOUT 2022-01-03..2026-10-28 (descriptive only).

**Deciding first test (MINE).** If |mean x| < 0.5 for all of H1-H3 → STOP; all are NULL.

**Verdict per hypothesis** (MINE ∪ VERIFY). verdict_v2 on x, with side = the sign of the MINE mean and α = 0.05/6. SUPPORTED requires all of:
- |mean| ≥ 0.5;
- block bound beyond 0;
- the VERIFY mean has the same sign;
- ≥ 12/18 years on that side;
- max year share ≤ 0.25;
- ≥ 200 days and ≥ 100 tickers.

WEAK / NULL as verdict_v2.

**Reported, descriptive only.** For events and the control, each window:
- a 3-3 pivot within the next 5 rows: low (LL / HL), high (HH / LH), either;
- forward 5 / 10 / 20-bar return from the next open, raw and date × band × ATR cell-excess;
- MFE / MAE over 20 bars from the next open;
- x by RSI zone, vol_bucket at t, L present at t (l_sig non-empty), and price band.

**What would change my mind:** an effect that disappears once RSI zone and ATR are matched is volatility, not sequence.

**Consequence:** none automatic; any display or Brain change is the user's decision.
