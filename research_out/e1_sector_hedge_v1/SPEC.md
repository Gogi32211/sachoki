# E1_SECTOR_HEDGE_V1 — E1 vs its sector ETF (market-neutral) · SEALED 2026-10-30

User 2026-10-30: "spy sul mzrdadi iyo da ar vici rato vadarebt spy. seqtorebs rom shevadarot ar jobia?" → plan approved "ki". Committed before any outcome.

Prior:
- E1_ACCOUNT_V1 (9192a59): the SPY-hedged E1 trade is −0.70 (MINE −0.16).
- E1 vs the matched opportunity set is +1.46.
- The IWM-hedged core book is −0.78.

**Trades.** The same 7,371 E1 trades as E1_ACCOUNT_V1, built by the same code path: AR ≥ 2.9523, entry at open R+1 + 15 bp, trail_v2 exit.
Windows by entry date: MINE 2013-01-02..2018-12-31 · VERIFY 2019-01-02..2023-12-29 · HOLDOUT 2024-01-02..2026-10-28 (descriptive only).

**Sector.** The event's CIK → the SIC code in the SEC bulk submissions file (source_data/sec/submissions.zip, the current SIC of the filer) → SPDR ETF:

| SIC | ETF |
|---|---|
| 0100-0999 | XLP |
| 1000-1099, 1400-1499 | XLB |
| 1200-1399 | XLE |
| 1500-1799 | XLI |
| 2000-2199 | XLP |
| 2200-2399 | XLY |
| 2400-2499, 2600-2699 | XLB |
| 2500-2599 | XLY |
| 2700-2799 | COMM |
| 2800-2829, 2850-2899 | XLB |
| 2830-2839 | XLV |
| 2840-2849 | XLP |
| 2900-2999 | XLE |
| 3000-3099, 3200-3399 | XLB |
| 3100-3199 | XLY |
| 3400-3569 | XLI |
| 3570-3579 | XLK |
| 3580-3629 | XLI |
| 3630-3659 | XLY |
| 3660-3679 | XLK |
| 3680-3699 | XLI |
| 3710-3719 | XLY |
| 3720-3799 | XLI |
| 3800-3819 | XLI |
| 3820-3829 | XLK |
| 3830-3859 | XLV |
| 3860-3999 | XLY |
| 4000-4799 | XLI |
| 4800-4899 | COMM |
| 4900-4919, 4926-4949, 4962-4999 | XLU |
| 4920-4925 | XLE |
| 4950-4961 | XLI |
| 5000-5199 | XLI, except 5120-5129 XLV, 5140-5149 XLP, 5170-5179 XLE |
| 5200-5999 | XLY, except 5400-5499 and 5910-5919 XLP |
| 6000-6499, 6700-6797, 6799 | XLF |
| 6500-6599, 6798 | REIT |
| 7000-7299 | XLY |
| 7300-7309, 7320-7369, 7380-7399 | XLI |
| 7310-7319 | COMM |
| 7370-7379 | XLK |
| 7500-7599 | XLY |
| 7800-7899 | COMM |
| 7900-7999 | XLY |
| 8000-8099 | XLV |
| 8200-8299 | XLY |
| all other 8xxx | XLI |
| missing or any other code | SPY |

- COMM = XLC from 2018-06-19, before that XLK.
- REIT = XLRE from 2015-10-08, before that XLF.
- An event whose entry date precedes its ETF's first bar uses SPY.

**Prices.** Massive daily 1D for XL*, IWM and SPY, plus Massive cash dividends: TR_t = TR_{t−1} · (close_t + div_t) / close_{t−1}, with the TR open on the same scale.
- Hedge return over the trade: from the ETF TR open on the entry day to the ETF TR open of the exit day (open exits) or the ETF TR close (intraday or end exits). This is the same rule as E1_ACCOUNT_V1's SPY leg.

**Deciding first test (MINE).** If the mean of x_sec = trade − sector ETF ≤ 0 → STOP, and H1-H3 are NULL. Everything is still reported.

**Hypotheses** (k = 3, one-sided > 0, α = 0.05/3; MINE ∪ VERIFY):
- H1: x_sec > 0.
- H2: x_iwm = trade − IWM > 0.

For H1 and H2, PASS requires all of:
- stationary block bootstrap bound over entry days (mean block 20) > 0;
- MINE and VERIFY means > 0;
- ≥ 8/11 years > 0;
- ≥ 200 days and ≥ 100 tickers.

- H3: a hedged K = 10 account.
  - Each slot is long the E1 stock and short an equal value of its sector ETF. Size = equity at the previous close / K.
  - Idle money and margin earn 0. Short borrow costs 0.5 %/yr on the ETF value. The ETF leg costs 1 bp per side.
  - Daily mark-to-market. 200 random orders when entries exceed free slots.
  - PASS if, in BOTH MINE and VERIFY: median CAGR > 0, median Sharpe ≥ 0.5, and ≥ 75 % of orders have CAGR > 0.

**Reported, descriptive only.**
- x_sec by sector, AMC / BMO, price bands.
- The SPY hedge for reference.
- Shares of events mapped to SPY (no SIC, or before the ETF existed).
- HOLDOUT; FULL 2013-26.
- The H3 account max DD.

**What would change my mind:**
- H1 ≈ H2 ≈ SPY hedge → the sector does not matter; E1 names simply lag large caps.
- H1 > 0 but H2 < 0 → the difference comes from sector composition.

**Consequence:** none automatic. A positive H1 + H3 would be the first strategy independent of the index level; wiring it is the user's decision.
