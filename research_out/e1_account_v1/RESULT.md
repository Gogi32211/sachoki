# E1_ACCOUNT_V1 — RESULT · first test STOP · T1 / T2 / T3 FAIL

Sealed 7e33e82; one run (run.py).
- E1 rebuilt exactly: AR cut 2.9523 (assert), trail exit identical to Book2 R2 (max diff 0.0).
- 7,371 E1 trades: MINE 3,107 · VERIFY 2,335 · HOLDOUT 1,929.
- SPY = total return with Massive dividends.

**First test (MINE): STOP.** The SPY-hedged trade mean is −0.16 (≤ 0).

**T1 — hedged trade (E1 − SPY over the same entry → exit): FAIL.**
- MINE ∪ VERIFY: mean −0.70, median −2.50, block bound −1.73, 5/11 years.
- By window: MINE −0.16 · VERIFY −1.41 · HOLDOUT −1.41.
- Raw E1 trade +1.50 vs SPY over the same days +2.19.
- AMC −0.40 / BMO −1.14.
- Price bands: $8-21 +0.33 · $21-89 −1.06 · ≥ $89 −0.69.

**T2 — K = 10 account (idle in SPY TR) vs SPY TR: FAIL.**

| window | E1 K10 CAGR (median, p10-p90) | Sharpe | max DD | orders > SPY | SPY TR CAGR / Sharpe / DD |
|---|---|---|---|---|---|
| MINE 2013-18 | 13.2 % (10.7-16.5) | 0.82 | −23.9 % | 72 % | 11.7 % / 0.92 / −19.3 % |
| VERIFY 2019-23 | 10.6 % (6.6-15.2) | 0.51 | −42.6 % | 7 % | 16.0 % / 0.80 / −33.7 % |
| HOLDOUT 2024-26 | 4.9 % (−0.3-11.4) | 0.33 | −26.3 % | — | 20.5 % / 1.28 / −18.8 % |
| FULL 2013-26 | 10.3 % (7.7-13.3) | 0.57 | −45.1 % | — | 14.8 % / 0.91 / −33.7 % |

- The slots bind: 91 % of E1 events are skipped, and on average 9.2 of 10 slots are full.
- K = 20 helps a little (FULL 11.5 %, Sharpe 0.65) and K = 5 hurts (8.8 %).
- Idle money in cash instead of SPY: VERIFY 5.9 %.
- The every-E1 sleeve: FULL 8.7 %, DD −53 %.

**T3 — E1 account vs the matched random-stock placebo account (K = 10): FAIL**, because VERIFY misses p90.
- MINE: E1 13.2 % vs placebo median 2.2 % (p90 7.6 %) → above p90.
- VERIFY: E1 10.6 % vs placebo median 5.2 % (p90 11.7 %) → below p90.

**Reading.**
- E1 selection is real information relative to comparable stocks: an E1 account beats a random matched-stock account by about +5…+11 pp/yr.
- But the stock universe it picks from ($8+, small/mid) earns about 0 per trade under the Book exit, far below SPY. E1's +1.5 pp lifts it only to roughly SPY level in 2013-18, and below SPY with deeper drawdowns afterwards (2019-26).
- This is the same law as CORE_ACCOUNT / MARKET_NEUTRAL / LARGECAP: per-trade relative edge ≠ index-beating account.
- The stock-signal account line stays CLOSED, E1 included. E1 remains a relative-strength / selection signal.
