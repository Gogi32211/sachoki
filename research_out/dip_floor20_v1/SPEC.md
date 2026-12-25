# DIP_FLOOR20_V1 — spec (plan approved by the user 2026-12-26 "ki, daluqe da gaushvi")

**Question.** Is buying a dip inside an uptrend better than owning other stocks for 20 trading days? spec.json is binding.

## Data contract
- Book21 stitched frame. Universe 5,637,980 stock-days outside the day's 1,500 most traded; 0 of them were looked at before with this rule.
- Outcome-free counts: 59,766 first days, 4,933 dates, 5,729 tickers. (The plan said 62,842: that count used the split-adjusted price and
  had not yet removed Book21's ineligible days.)
- `check_frame.py --features`: PASS with one warning — 2009 is thin because few stocks were above $8 after the crash; a real market state, not a feed gap.
- Everything is known at the close of t; entry is the next open.
- 9.7 % of the top-1500 ok rows were not matched to the seen list, but the rank > 1500 condition keeps all of them out.

## What this test can and cannot say
- New stocks, but the same calendar: the dates were seen, so market-wide day effects are shared with the discovery sample. Not fully independent.
- 48,547 of the 59,766 events have no already-seen bar of the same stock within 20 bars; that subset is reported.
- "Market" = the average of this universe the same day (smaller stocks), not SPY. SPY is descriptive.
- On the seen stocks the rule gave +0.34 vs the market and +0.23 vs uptrend stocks; the round-trip cost is 0.30, so even a pass is probably not a stand-alone trade.
