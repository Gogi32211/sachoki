# E1_ACCOUNT_V1 — an E1-only account vs SPY · SEALED 2026-10-30

User 2026-10-30, after the two-week review: "ki, gegma dawere E1 angarishze" → plan approved "ki, daamtkice da daiwye". Committed before any outcome.

Prior:
- E1 (EARN_E123_V1, d4bbd04 / e31f599) is +1.46 pp vs the matched opportunity set, 11/11 years. HOLDOUT is +0.41.
- Every earlier account test on our signals lost to SPY (CORE_ACCOUNT_HIST, MARKET_NEUTRAL_HIST, LARGECAP_HIST).
- The SPY-hedged every-fire trade on the core book was −0.75.

**Events.** Exactly EARN_E123_V1's E1, rebuilt by the same code path:
- Book2 frame on bars_hist_2026 (survivorship-free), 2013-01-02..2026-10-28.
- HIGH-timing events from earn_timing.parquet, mapped by (ticker as of event, reaction session R).
- AR = (c_R / c_{R−1} − 1 − SPY over the same two sessions) / ATR%_{R−1}; E1 = AR ≥ 2.9523 (the sealed MINE p90).
- R must be Book2-eligible.

**Trade.** Entry at open R+1 + 15 bp. trail_v2 exit: 15 % hard stop, trail clip(12 × ATR%, 15-60 %) from the peak of earlier bars, ≤ 60 bars, gap-realistic, exit cost 15 bp. Delisted series exit at their last bar.

**SPY.** Total return from spy_1d (open / close) plus Massive cash dividends on the ex-date: TR_t = TR_{t−1} · (close_t + div_t) / close_{t−1}. The TR open is scaled by the same factor.

**Windows.** MINE 2013-01-02..2018-12-31 · VERIFY 2019-01-02..2023-12-29 · HOLDOUT 2024-01-02..2026-10-28 (descriptive only).
- A trade belongs to the window of its entry date.
- Each account starts fresh at its window start, and positions open at the window end are marked to market at the last close.

**Deciding first test (MINE).** Hedged trade x = trade return − SPY TR return from the entry open to the exit. If mean x on MINE ≤ 0 → STOP, and T1-T3 are NULL.
- SPY exit price: the open of the exit day when the stock exits at an open, otherwise the close of the exit day.
- Accounts are still computed and reported descriptively.

**T1 — hedged trade > 0.** On MINE ∪ VERIFY, using the stationary block bootstrap over event days (mean block 20), one-sided at α = 0.05/3. All of:
- block bound > 0;
- MINE mean > 0 and VERIFY mean > 0;
- ≥ 8/11 years > 0;
- ≥ 200 days and ≥ 100 tickers.

**Account.** K slots with equal weight.
- Size = equity at the previous close / K.
- Idle money is held in SPY TR, and positions are funded by selling SPY at the TR open.
- Exit proceeds are reinvested in SPY at the close of the exit day.
- The SPY switch costs 1 bp each way.
- No second position in a ticker that is already held.
- When a day has more entries than free slots, the order among that day's candidates is random. There are 200 seeded orders for K = 10 and 50 for K = 5 / 20.
- Daily mark-to-market at closes; CAGR, max drawdown and Sharpe (daily, √252) are reported.

**T2 — K = 10 account > SPY TR.** In BOTH MINE and VERIFY, all of:
- median-order CAGR > SPY TR CAGR;
- median-order Sharpe > SPY TR Sharpe;
- ≥ 75 % of orders with CAGR > SPY TR CAGR;
- median max DD no more than 10 pp deeper than SPY's.

**T3 — E1 selection > matched placebo.**
- Placebo account: every E1 event is replaced by a random different eligible stock with the same signal date, price band and ATR quintile (Book2 cells), then run through the same K = 10 account with a random order. There are 200 placebo draws.
- PASS if, in BOTH MINE and VERIFY, the E1 median-order CAGR > the 90th percentile of the placebo CAGRs.

**Reported, descriptive only.**
- K = 5 / 20.
- Idle money in cash (0 %) instead of SPY.
- An unconstrained "every E1" sleeve: equal weight over all open E1 positions, SPY when none are open.
- Slot utilisation and the share of E1 events skipped for lack of a slot.
- AMC / BMO and price bands of the hedged trade.
- HOLDOUT; full 2013-26.

**What would change my mind:** if T1 passes but T2 fails, E1 is real per trade but its seasonal clustering and the slot limit keep it from beating the index.

**Consequence:** none automatic; account or Brain wiring is the user's decision.
