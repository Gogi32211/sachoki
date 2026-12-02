# TZ_ARROWS_TF — 1D arrows research on 1W and 1M (plan fixed before running, 2026-12-02 17:50)

User 2026-12-02: "TZ igivenairi kvleva isrebit rac gavaketet 1D, exla rom gavaketot 1W da 1M ze da vnaxot iq rogori shedegebi gveqneba" → 5-line plan → "ki, daiwye".

1. **Question.** Do T/Z codes on weekly and monthly bars sit at the start (↑) or the end (↓) of a move? Do arrows (families of good or bad signs) pick the better bars within a code, as on 1D?
2. **Data and first check.**
   - Weekly (Mon-Fri) and monthly bars are built from the lake's daily bars, per chain (`build_tf.py`); only complete periods are kept, 2004-26.
   - All 25 codes come from `backend/signal_engine.compute_signals`.
   - Contract: weekly codes vs the app's 1W codes must agree ≥ 95 %. **Result: 99.6 % (40 tickers, 10,188 weeks) — PASS** (`CONTRACT.json`).
   - The app has no 1M timeframe, so monthly codes exist only in this computation.
3. **Arrows.** The 1D AUTO procedure (`tz_arrows_v2/run_auto.py`) applied per code (`run_tf.py`):
   - signs are selected only on 2004-12, with a shuffle-calibrated |t| threshold; if no threshold passes, it is forced to 2.5 and labelled exploratory;
   - families form at Jaccard ≥ 0.6; an arrow is ↑ at score ≥ +2 and ↓ at score ≤ −2;
   - tested on 2013-21 and 2022-26.
   - Period bars are stamped on their last daily row. Outcome horizon: 1W = 20 trading days, 1M = 63.
   - Atom windows: the period's last day, or its last 6 days.
   - Minimum atom n: 1W 300 (as on 1D), 1M 100.
4. **Comparison.** Bars of the same code without an arrow, matched on era × ATR quintile × price band; liquid-500 reported separately.
5. **Bar.**
   - Per-side status follows `tz_arrows_v2/BATCH_RULE.md` unchanged (`classify_tf.py`): passed / exploratory / weak / none.
   - A move-phase atlas (`phase_tf.py`) is added for both timeframes, plus a comparison with 1D.
   - Descriptive: nothing in the app or the Brain changes until the user has seen the results.
