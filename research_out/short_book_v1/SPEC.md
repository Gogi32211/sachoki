# SHORT_BOOK_V1 — sealed spec (2026-11-01, user "ki, daamtkice da daiwye")

Which known "contrarian" effect is a PROFITABLE SHORT after all costs? Measuring unit = A1 (Book21.short_book(), seal 63f68d0):
short at the next open, 15 % hard stop above, ATR×12 trail above the trough, 60 bars; RS2 = short return after 15 bp
each side + borrow (GC 3 % / HTB 20 % a year) + dividend 1.5 % a year; AS2 = RS2 − mean RS2 of the same date × price band
× ATR-quintile cell. Baseline: a random short loses −3.5 % per trade.

## Candidates (all known at the signal bar's close; per ticker)
- S1 EXPLOSION — close / close 10 bars back − 1 ≥ +30 %; first day of the condition.
- S2 SHOCK_NO_REPORT — AR = (day return − SPY return) / prior ATR% ≥ 2.95 (the E1 cut) and no earnings reaction session
  (earn_stage0 earn_timing, HIGH or MEDIUM) within ±3 sessions.
- S3 SUB200_RALLY — close < EMA200 and EMA9 > EMA20 > EMA50; first day of the condition.
- S4 FAILED_BREAKOUT — high > max(high of the prior 20 bars) but close < that max and close in the lower third of the day's range.
- S5 POST_PEAK — within 20 bars after an S1 day, close ≤ 90 % of the max close of the last 10 bars; first day per S1 episode.
Universe: b.ok & finite RS2 & AS2. Windows (purged in_window): MINE 2004-01-02..2012-12-31, VERIFY 2013-01-02..2021-12-31,
HOLDOUT 2022-01-03..2026-10-28 (reported, non-independent).

## T0 — deciding first test (MINE)
**STOP if no candidate has mean RS2 > 0 AND mean AS2 ≥ +0.3.**

## Main (k = 5, α = 0.05/5, judged on MINE ∪ VERIFY)
**SUPPORTED:** mean RS2 ≥ +1.0 %, mean AS2 ≥ +0.5 with block bound > 0, AS2 > 0 in MINE and in VERIFY, ≥ 12/18 years
AS2 > 0, no year > 25 % of the summed yearly AS2, ≥ 200 days, ≥ 100 tickers. **WEAK:** AS2 ≥ +0.3 and day bound > 0. Else NULL.
Reported for each: hard-stop share (RS2 ≤ −15), worst 1 % RS2, HTB share, price bands. Descriptive 2018+: short interest
days-to-cover terciles (joined on known_from ≤ signal date) → RS2 and stop share. Nothing is built without the user's yes.
