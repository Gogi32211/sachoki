# TRIPLE_HIST_V1 — 💠 red L34 + 🟢REV + ▲4H on 20 years · SEALED 2026-10-30

User 2026-10-30, about the bright-yellow ·L34² chip: "minda amisi gatestva gaakete 20 welze monacemi". Committed before any outcome.

**The claim** (project_l34_red_triple, 2026-07, 2021-26 path-sim, old method): on the 🟢REV base each leg adds monotonically. REV alone +1.09 → + red L34 +1.32 → + ▲4H +1.49 → **all three +1.89 %** (TRAIN +1.98 ≈ TEST +1.80, n 7,075).

The Superchart chip is bright exactly when the bar is red L34 AND rev_buy AND h4_rev_today. 2004-21 is out of sample for this claim.

**Legs**, all known at the close of day t:
- **red L34**: hist DB l_sig = 'L34' and close < open.
- **🟢REV** (rev_buy, main.py definition): 30 ≤ RSI14_t ≤ 55; min(RSI14 over t−4..t) < 38; close_t > close_{t−1}; beta_score_t ≤ 13.
- **▲4H** (h4_rev_today): rev_4h = True in hist_data/mtf_rev_signals.parquet (MTF_ZERO reconstruction, parity 100 % with the live definition). Only days with mature_4h = True count; elsewhere the leg is UNKNOWN and the bar is excluded from every arm.

**Frame.**
- Book2 trail_v2 on bars_hist_2026, with entry at the open of t+1 (+15 bp). A2 = excess vs the date × price band × ATR-quintile opportunity set.
- DB rows (hist DB, ≤ 2021-12-31) are joined on (ticker, date) with the shape check (c/o, h/l within 1e-3). The signal bar must be Book2-eligible with finite A2.
- Windows (purged in_window): MINE 2004-01-02..2012-12-31 · VERIFY 2013-01-02..2021-12-31.
- 2022-26 is the discovery era: it is not tested, and no HOLDOUT exists (rev_4h history ends 2021).

**Arms** (all restricted to bars with mature 4H information):
- REV = rev_buy;
- TRIPLE = REV & red L34 & ▲4H.

**Deciding first test (MINE).** STOP, with all NULL, if both:
- mean A2[TRIPLE] < 0.5;
- mean A2[TRIPLE] − mean A2[REV] < 0.5.

**Hypotheses** (k = 3, one-sided > 0, α = 0.05/3, MINE ∪ VERIFY):
- **H1.** A2[TRIPLE] > 0 → verdict_v2(side +1), plus MINE and VERIFY both > 0.
- **H2.** A2[TRIPLE] − A2[REV without (red L34 & ▲4H)] > 0. Uses a contrast stationary block bootstrap over event days (mean block 20). SUPPORTED requires all of:
  - Δ ≥ 0.5;
  - bound > 0;
  - MINE and VERIFY Δ > 0;
  - ≥ 12/18 years > 0;
  - max year share ≤ 0.25;
  - ≥ 200 days and ≥ 100 tickers per arm.
- **H3.** A2[REV] > 0: the base the chip builds on. verdict_v2, plus MINE and VERIFY > 0.

**Reported, descriptive only.**
- The ladder REV → + red L34 → + ▲4H → both, per window.
- Green L34 + REV + ▲4H (the "trap" claim).
- REV + red L34 + mtf_echo (4H or 1H on t or t−1).
- Price bands.
- Coverage of mature 4H.
- The median and raw R2.

**Consequence:** none automatic. The chip's colouring and tooltip are the user's decision.
