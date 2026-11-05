# STOP_WIDE_ACCT_V1 — sealed 2026-11-05

**Question.** Does widening the Brain's hard stop from −15 % to −20 % or −25 % (trail floor widened the same) give a
better ACCOUNT than the current Book exit, crashes included?

**Origin.** STOP_MAP_V1: per trade F20 +0.14 / F25 +0.18 pp (2013-21), but the worst 5 % of trades lose −20 / −25 %
instead of −15 %. A per-trade mean cannot decide a risk change.

**Account.** The live `book_equal` geometry: 10 equal-weight slots, one per ticker, sector ≤ 40 %, no throttle. Candidates
= 30 historical Edge setups (one per ticker-day), entry next open, random order per day (the pool has no working rank).
50 paired runs (10 seeds × 5 start offsets), BOOK / F20 / F25 on identical streams.

**Windows.** One continuous 2004-21 run; metrics on MINE 2004-12 and VERIFY 2013-21. 2022-26 = a separate run on prod
codes, descriptive.

**Bar (k = 2).** First test: Sharpe better in < 25/50 MINE runs → STOP. BETTER = in both windows Sharpe better in ≥ 40/50,
median maxDD not worse than −3 pp, median CAGR change > 0. WORSE = mirror. Else NO_CLEAR_DIFFERENCE.

**If better.** A proposal for the user's ✅. Nothing changes before.
