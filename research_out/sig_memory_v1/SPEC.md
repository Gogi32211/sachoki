# SIG_MEMORY_V1 — do signal edges persist? (cross-signal momentum of A2) · SEALED 2026-10-31

User 2026-10-31: "20 wlis ganmavlobashi yvelaferi ertnairad ver iqneba. bazari cikluria da signalebic cikluri iqneba … analitika unda movifiqrot smarti" → 3-step programme, step 1 plan → "ki, daamtkice da daiwye". Committed before any outcome.
Question: a cyclical signal is only usable if its regime can be recognised in advance. Step 1 asks the cheapest version: does a signal's RECENT edge predict its NEXT edge (persistence across ~50 signals, 2004-2026)?

**Frame.** Protocol v2.1 Book21 2004-01-02..2026-10-28, trail_v2, entry open t+1 + 15 bp, A2 = excess vs date × price band × ATR quintile. U = Book21-eligible bars with finite A2.
**Signal list (fixed now, 52):** TZ codes of bar t (stitched DB, shape check): T1 T1G T2 T2G T3 T4 T5 T6 T9 T10 T11 T12 · Z1 Z1G Z2 Z2G Z3 Z4 Z5 Z6 Z7 Z9 Z10 Z11 Z12 (25) · RSI(14) < 30 / 30-40 / 40-50 / 50-60 / 60-70 / ≥ 70 (6) · app CCI(20) < −200 / −200..−100 / −100..0 / 0..100 / 100..200 / ≥ 200 (6) · SPY-RS ✅ / ❌ (close/SPY vs EWM200, min 120) (2) · vol_bucket W / L / N / B / VB (5) · open vs previous close < −2 % / −2..−0.5 % / ±0.5 % / +0.5..+2 % / > +2 % (5) · price band $5-21 / $21-89 / ≥ $89 (3). Signals overlap by design.
**Monthly series.** For each signal and calendar month: the events (bars of U in the signal) dated in that month and their A2.
**Ranking at month m** (decided at the first session of m): trailing score = pooled mean A2 of the signal's events dated in months m−3−L … m−4 (L months; the 3-month embargo guarantees every 60-bar outcome in the window closed before m). Needs ≥ 100 events.
**Forward:** pooled mean A2 of the signal's events dated in months m, m+1, m+2 (needs ≥ 100 events).
**Rank IC(m)** = Spearman(trailing, forward) across signals available at m. Months m from 2004-01 + 3 + L to 2026-07.
**Hypotheses** (k = 2): H1 L = 6 · H2 L = 12. α = 0.05/2, one-sided.
**Deciding first test:** mean IC ≤ 0.03, or IC < 0 in 2 of the 3 eras (2004-12 / 2013-21 / 2022-26 by month m) → STOP, NULL.
**SUPPORTED:** mean IC ≥ 0.05 · lower bound (stationary block bootstrap over months, mean block 12) > 0 · mean IC > 0 in all 3 eras · top-quintile − bottom-quintile forward A2 spread (signals ranked by trailing score, equal weight) ≥ +0.3 pp on average and above the 95th percentile of its placebo (trailing scores shuffled across signals within each month, 500 permutations).
WEAK = mean IC ≥ 0.03 with bound > 0. Else NULL.
**Descriptive:** IC per era and per year, hit rate (share of months IC > 0), spread per era, the most/least persistent signals (autocorrelation of each signal's own quarterly A2).
**Consequence:** PASS → step 3 (walk-forward rotation, own seal). FAIL → step 2 (pre-defined market states, own seal).
