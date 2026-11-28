# E1_BOOK_V1 — sealed 2026-11-29 (k = 2)

**Account.** Every E1 event gets a position of 2.5 % of equity, with at most 40 open, Book exit, and one position per ticker.

| variant | idle capital |
|---|---|
| OVERLAY | held in SPY |
| SLEEVE | held in cash |

**Tests.**
- **H1 OVERLAY vs SPY:** Sharpe better in ≥ 40/50 paths and median CAGR > SPY, in both MINE 2004-12 and VERIFY 2013-21.
- **H2 SLEEVE:** median Sharpe ≥ SPY's in both windows.
- **First test:** STOP if MINE OVERLAY beats SPY's Sharpe in < 25/50 paths.

**Controls.** Random candidates (placebo) and report-less shocks. Sizes of 1.5 % and 5 % are descriptive. HOLDOUT 2022-26 is descriptive.

**Honesty.** E1 events are seen on 2004-26. This test checks only whether the account construction turns the edge into a portfolio that beats SPY.
