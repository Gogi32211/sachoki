# TZ_ARROWS_INTRA — 1D arrows research on 4H and 1H (plan fixed before running, 2026-12-02 19:35)

User 2026-12-02: "amas rom movrchebit mere minda rom igive logika gavaketot 4H da 1H taimfreimebze … saerto surats Sevxedavt" → 5-line plan → "ki, daiwye".

1. **Question.** Do T/Z codes on 4H and 1H bars sit at the start or the end of a move? Do arrows pick the better bars within a code? Then the five-TF picture: 1M, 1W, 1D, 4H, 1H.
2. **Data and first check.**
   - Existing stores, regular session 09:30-16:00 ET (4H ×2 a day, 1H ×7): 2003-21 `hist_{tf}.duckdb` (READ_ONLY) and 2022+ `bars_from_1m`.
   - Universe = the previous day's point-in-time liquid-500, because all names on 1H would be about 160 M bars.
   - Prices are rescaled to the lake's daily basis (split seams).
   - Codes come from `signal_engine` on the continuous sequence.
   - Contract: ≥ 95 % agreement with the stored `t_sig`/`z_sig` of the hist store, 2004-21, else stop (`build_intra.py`).
3. **Arrows.** The 1D AUTO procedure (`run_intra.py`):
   - **Atoms:** the previous day's daily lake atoms (an intraday bar cannot know today's marks), with windows "previous day" and "previous 6 days"; plus `C:bin`, the bar of the day.
   - **Outcome:** 20 bars of the same TF, entry at the next bar open.
   - **Market:** the same day × bin mean over universe bars.
   - **Clusters:** trading days.
   - **Selection and tests:** selection on 2004-12; tests on 2013-21 and 2022-26.
4. **Comparison.** Bars of the same code without an arrow, matched on era × ATR quintile × price band of the previous day.
5. **Bar.**
   - Status rule: `tz_arrows_v2/BATCH_RULE.md` unchanged (via `tz_arrows_tf/classify_tf.py`).
   - Also reported: a move-phase atlas (`phase_intra.py`) and a five-TF comparison.
   - Nothing changes in the app until the user has seen the results.

**Implementation fix, 2026-12-02 19:50, before any outcome was read.**
- **Problem:** the first 4H build passed the contract at only 95.1 % (Z12 37 %, T11 80 %). A per-day price factor (official close / last intraday close) moved by the closing-auction gap every day. That broke the open-vs-previous-close ties on each day's first bar.
- **Fix:** the factor is now carried along the chain and changes only on a jump of 3 % or more (a split or basis seam).
- **Result:** contract 99.99 % (first bin 99.97 %, other bins 100 %). The partial 4H arrow files from the stopped run were deleted unread.
