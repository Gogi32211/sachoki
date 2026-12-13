# QM_BREAKOUT_V1 — spec (sealed 2026-12-14; plan approved by the user "ki, daiwye")

**Question.** Does the Qullamaggie breakout system — momentum leader, tight pause on the 10/20-day averages, breakout entry with the
stop at the low of the day, partial sale after a few days, trail on the 10-day average — run exactly by mechanised rules, make money
after costs on 2004-21, and does it beat the same mechanics on an ordinary breakout?

**Why.** The components were tested separately before (tight stops, break-even stops, base breakouts, Zanger's flag) and failed;
the complete system with its asymmetric exit never was. The video's arithmetic (3 winners of +10 R in 10 trades) implies about
+2.3 R per trade.

## Data contract
- Daily: Book21 stitched frame 2004-01-02 … 2026-10-28 (split-adjusted, 1,056 renames joined). Universe rows need ≥ 130 bars of
  history and no seam / bad print within −60 … +22 bars (stitched_seam_audit).
- Intraday: 1m archive (A ≤ 2021, B ≥ 2022, C delisted), regular session 09:30-16:00 ET of the entry day only. 1m prices are put
  on the frame basis by f = frame close / 1m close of that day; a day is dropped if the converted 1m open differs from the frame
  open by more than 0.5 % or it has fewer than 150 regular-session minutes with a trade. (The usual 300-minute floor would drop 26 % of
  setup days and 19 % of control days — a thin tape during the pause is part of the setup — so it was set to 150 before sealing, with no
  trade result computed.)
- Every input of the decision is known at the close of t; the entry happens on t+1 when price trades through the trigger.
  `features.py` computes no trade result. The two post-entry session facts it stores (lowest low after the entry bar, open of the
  first later bar at or below the earlier session low) are price-path facts the simulator needs to book a same-day stop.
- Contract check (check_frame.py --features, 2026-12-14): **PASS with one warning.** 57,124 candidate rows (SETUP 8,827 of which H1 2,566 · CTRL 30,695 ·
  LNB 17,602), no duplicate rows, no price step > 35 %. 1m file found for 98.4 % / 99.7 % / 98.9 % of candidates (2004-12 / 2013-21 / 2022-26);
  dropped as thin sessions 2.5 % / 1.4 % / 1.2 % (SETUP / CTRL / LNB), dropped on the open guard 2.2 % / 1.1 % / 1.7 %; 7,381 SETUP days have a trigger bar.
  WARN thin year 2005 (1,049 rows): answered — 2005 was a low-volatility year with few ADR ≥ 4 % leaders (2009 and 2020-21 are the busy ones);
  it is the event count, not a feed gap (the 1m match rate is flat across years).

## Rules (mechanised from the video)
| part | rule |
|---|---|
| universe | close ≥ $8 · close × 20-day average volume ≥ $10 M |
| leader | max(return over 21, 63, 126 bars) ≥ +30 % |
| ADR | mean(high / low − 1) over 20 bars: ≥ 5 % (H1) / ≥ 4 % (H2) |
| pause | 10-40 (H1) / 5-40 (H2) bars since the 40-bar highest high; close ≥ 75 % of it; last-5-bar mean range ≤ 0.75 × ADR; min low of the last 5 bars above the 5 before; \|close / SMA10 − 1\| ≤ ADR; SMA20 ≥ SMA50; close ≥ SMA20 and SMA10 ≥ SMA20 (H1) / close ≥ 0.98 SMA20 and SMA10 ≥ 0.99 SMA20 (H2) |
| level | highest high of the last 5 bars |
| entry | t+1: first 1m bar from 09:35 ET whose high exceeds max(level, high of 09:30-09:34); price = max(trigger, that bar's open) |
| stop | session low before the entry bar; skip if (entry − stop) / entry > ADR |
| exit | same day: later bar at or below the stop → min(stop, its open). Later days: open ≤ stop → open; low ≤ stop → stop. Close of the 4th session (entry day = 1) above entry → sell half, stop of the rest = entry. Daily close below SMA10 → rest out at the next open. Cap: close of the 120th bar. |
| costs | 0.15 % per side |
| unit | R_eff = return / max(stop distance, 4 %) — account % per trade at 1 % risk with the 25 % position cap |

One position per ticker at a time inside each hypothesis stream.

## Control (same mechanics)
Stocks of the same universe that are not leaders, on the same entry day, same ATR-quintile × price-band cell, also trading above
their own 5-bar high that day; the same trigger, stop rule, exits and costs. Up to 6 per cell (seeded); a trade needs ≥ 3 valid
controls. x = R_eff(trade) − mean R_eff(cell controls).

## Tests (k = 2, α = 0.025 one-sided)
- **H1_LITERAL** — the video's numbers (ADR ≥ 5 %, pause ≥ 10 bars).
- **H2_WIDE** — ADR ≥ 4 %, pause ≥ 5 bars, 2 % / 1 % tolerance on the averages (H1 is a subset).

**First test (per hypothesis).** STOP if the MINE (2004-12) mean R_eff of its trades is ≤ 0.

**Windows.** MINE 2004-01-02 … 2012-12-31 · VERIFY 2013-01-02 … 2021-12-31 · HOLDOUT 2022-01-03 … 2026-10-28 (reported, not
decisive). A trade belongs to a window if its entry day and its 120-bar cap (or the series' own end) lie inside it.

**Bar.** SUPPORTED = pooled x ≥ +0.10 R, block bound > 0, MINE and VERIFY x both > 0, pooled raw R_eff > 0, ≥ 12/18 years
positive, max year share ≤ 0.25, ≥ 200 entry days, ≥ 100 tickers. WEAK = pooled x ≥ +0.05 R and day bound > 0. Else NULL.

**Power (stated before the run).** About 1,900 daily triggers for H1 and 6,600 for H2 in 2004-21 before the intraday filters: the
test can see an effect of roughly +0.3 R or more; it cannot separate a +0.1 R edge from zero.

## Descriptive (no verdict)
R distribution (win %, mean win / loss, share ≥ 5 R and ≥ 10 R, hold, same-day stops) · SPY filter (SMA10 > SMA20, both rising)
on / off · SMA20 trail · the same decision bars with the Book exit · leaders without the pause (LNB) · by year · HOLDOUT ·
a simple account (1 % risk, 25 % cap, exposure ≤ 100 %) beside SPY.
