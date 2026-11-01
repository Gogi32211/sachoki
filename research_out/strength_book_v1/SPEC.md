# STRENGTH_BOOK_V1 — sealed spec (2026-11-01, user-approved plan)

Do three strength flags add up, beyond the best one alone?

## Flags at bar t (all known at close t; entry open t+1; Book21 trail_v2)
- **RS** = close/SPY > EWM200 of that ratio (min 120 bars).
- **E1** = an E1 reaction day at t−k, k = 0..19, same ticker. E1 as sealed in EARN_E123_V1: earn_stage0_v1 earn_timing
  timing_class HIGH, reaction_session R mapped by (ticker_asof_event, R) via Book21 rows_of("sym"); AR = (close/prev close − 1 −
  SPY return over the same two dates) / prev-bar ATR%; E1 = AR ≥ 2.9523 (the frozen MINE p90 cut from EARN_E123_V1).
- **CR** = crest sync (FOURIER_CYCLES_V1 STRONG_DOWN, default C1 200 / C2 55 / C3 18, thr 0.70, C1 > 0.5) at t−k, k = 0..4.
  ⚠ CR was found post-hoc on these years (FOURIER_CYCLES_V1, d94d085): its in-sample numbers here are descriptive; its
  confirmation is the separate forward seal CREST_FWD_V1 (SPEC_FWD.md).
- Rung L = RS + E1 + CR ∈ {0,1,2,3}.

## Measuring unit
Universe U = b.ok & finite A2 & finite RSI(14), dates 2013-01-02..2026-10-28 (frame loaded from 2004 for warm-up).
Outcome **EX** = A2 − mean A2 of all U bars on the same day in the same RSI bucket (<30/30-40/40-50/50-60/60-70/≥70).
**EXR** = same, but control = same-day same-bucket RS+ bars. Windows (purged in_window): MINE 2013-01-02..2018-12-31,
VERIFY 2019-01-02..2023-12-29, HOLDOUT 2024-01-02..2026-10-28 (non-independent, reported). Years 2013-2023 = 11.

## T0 — deciding first test (MINE)
add_E1 = mean EXR over E1 & RS bars; add_CR = mean EXR over CR & RS bars. **STOP if both < +0.15** (the book is just RS).

## Main tests (k = 3, α = 0.05/3, judged on MINE ∪ VERIFY)
- **H1 additivity:** EX(RS & E1 & CR) − EX(best single-only cell), the best of {RS only, E1 only, CR only} chosen on MINE.
- **H2 ladder:** mean EX by L monotone 0 < 1 < 2 < 3 in MINE and in VERIFY, and EX(L3) − EX(L1) on MV.
- **H3 E1 × RS:** EX(E1 & RS) − EX(E1 & ¬RS).
Contrasts use the two-sample day-block bootstrap (mb 20, 5000), one-sided at α.
**SUPPORTED:** contrast ≥ +0.5, block bound > 0, MINE > 0 and VERIFY > 0, ≥ 8/11 years > 0, max year share ≤ 0.25
(H2 also needs monotone in both windows); ≥ 200 days and ≥ 100 tickers in the smaller arm.
**WEAK:** contrast ≥ +0.3 and day bound > 0. Else **NULL**. Price bands $5-21 / $21-89 / ≥$89 reported.

## Descriptive (no verdict)
Overlap matrix of the flags; mean EX/EXR/raw A2/median/win by every cell of the 2×2×2 table per window; events per day by rung.
The account-level K10 book is not rebuilt here (account line closed, 📜 20-y retest): only events/day and raw R2 per rung are reported.
