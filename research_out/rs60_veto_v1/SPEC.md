# RS60_VETO_V1 — sealed 2026-11-05

**Question.** Among Brain Edge fires on RS-intact stocks, are the ones that already rose ≥ +16.75 % in 60 days
(P:ret60 top quintile, frozen 2004-12 cut) worse than the same day's other RS-intact fires? Veto / ×0.5 candidate.

**Origin.** L8.2: inside RS-intact stocks the 60-day move reverts (book60 IC −0.033 2004-22, 7/7 folds; −0.081 2023-26).
That was all stocks and already seen, so the historical part is **not blind**. New here: Edge fires as the unit,
a live-computable frozen cut, a same-day RS-intact control. The forward part is the clean test.

**Unit.** x = A_book60(arm fire) − mean A_book60 of that day's base fires (RS-intact, ret60 q1-q4). 30 historical Edge
setups, one row per ticker-day. MINE 2004-12, VERIFY 2013-21 (purged). 2022-26 on prod codes, descriptive.

**Bar.** First test: MINE mean > −0.25 → STOP. SUPPORTED = verdict_v2 veto side (≤ −0.5 pp, block bound < 0,
≥ 12/18 years, ≤ 0.25 year share, ≥ 200 days, ≥ 100 tickers) + VERIFY < 0. WEAK = ≤ −0.3 with day bound. Else NULL.

**Forward (if SUPPORTED/WEAK).** Prod fires 2026-11-06 → 2027-11-05, read on/after 2028-02-07: CONFIRMED ≤ −1.0 pp with
block upper bound < 0, ≥ 40 days.

**If confirmed.** A ×0.5 gate proposal for the user's ✅. Nothing changes before.
