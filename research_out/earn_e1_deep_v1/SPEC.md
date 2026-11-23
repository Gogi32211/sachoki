# EARN_E1_DEEP_V1 — sealed 2026-11-23 (user "ki, daaluqe da daiwye")

**Question.** E1 (earnings reaction ≥ 2.95 ATR over SPY, buy the next open, Book exit) was SUPPORTED on 2013-23 (+1.46, HOLDOUT +0.41).
Its windows started in 2013 only because SUE needed XBRL; E1 itself needs prices and the release time, which exist from 2003.
2004-12 has never been read for E1 → a clean replication window. Then: what strengthens it.

**Data.** earn_timing HIGH class mapped to the Book21 stitched frame (99.9 %), 2,419 E1 events in 2004-12. features.py builds every
variable without outcomes (contract: 0 duplicate (ticker, date), AR finite, mapping ≥ 99 % per year).

**Measure.** Protocol v3: M = Book R2 minus the same-day mean of all eligible bars (decides, bar +0.19); raw % shown.

| test | arm vs base | decides on | side |
|---|---|---|---|
| H1 | E1 mean M | FRESH 2004-12 | + |
| H2 | AMC − BMO within E1 | FRESH (2013-23 already seen) | + |
| H3 | least-liquid tercile − most-liquid tercile within E1 (cuts from 2013-18 E1 variables) | FRESH, VERIFY 2013-23 same sign | + |
| H4 | repeat E1 (previous report also ≥ 2.95) − first E1 | FRESH, VERIFY 2013-23 same sign | + |

k = 4, α = 0.0125 one-sided. **First test:** H1 FRESH < +0.19 → STOP, H2-H4 not computed.
SUPPORTED = mean ≥ +0.19, block bound > 0, ≥ 200 days, ≥ 100 tickers (each arm). WEAK = ≥ +0.095 with day bound > 0.
Descriptive only: bands, median, years, drop top-20, non-earnings shock control, HOLDOUT 2024-26 and why it shrank.
