# E1_SECTOR_HEDGE_V1 — RESULT · first test STOP · H1 / H2 / H3 FAIL

Sealed 0d6921b; one run (run.py). The first launch built trades only, because the script tail had not been written by a shell error; no outcome was computed. The tail was appended unchanged and the script re-run.
- 7,371 E1 trades, identical to E1_ACCOUNT_V1.
- Sector via SEC SIC: XLK 26 %, XLI 21 %, XLY 16 %, XLV 14 %, XLF 9 %, others ≤ 5 %. Only 0.35 % fall back to SPY. No missing hedge legs.

**First test (MINE): STOP.** E1 − sector ETF = −0.59.

| hedge (trade − ETF TR, same entry → exit) | mean M∪V | median | MINE / VERIFY / HOLDOUT | block bound | years > 0 | verdict |
|---|---|---|---|---|---|---|
| H1 sector ETF | −0.95 | −2.77 | −0.59 / −1.44 / −0.97 | −1.89 | 4/11 | FAIL |
| H2 IWM | +0.40 | −1.51 | +0.35 / +0.47 / −0.96 | −0.25 | 7/11 | FAIL |
| ref SPY (= E1_ACCOUNT_V1 T1) | −0.70 | −2.50 | −0.16 / −1.41 / −1.41 | −1.73 | 5/11 | — |

**H3 — long E1 / short sector, K = 10, 0.5 %/yr borrow: FAIL.**

| window | median CAGR | p10-p90 | Sharpe | max DD | orders > 0 |
|---|---|---|---|---|---|
| MINE | −0.7 % | −3.2 / +2.4 | −0.02 | −30 % | 37 % |
| VERIFY | −5.9 % | −9.5 / −1.8 | −0.34 | −38 % | 4.5 % |
| HOLDOUT | −8.2 % | — | −0.47 | — | — |
| FULL 2013-26 | −4.2 % | — | — | −63 % | 0 % |

**Descriptive.**
- By sector (h_sec): only XLV +0.93 and XLP +0.32 are positive.
  - XLK −1.29, although the SPY hedge for the same names is +0.37: a tech stock beats SPY but loses to XLK.
  - XLI −1.38, XLY −1.51.
- AMC −0.67 / BMO −1.39.
- Price bands: $8-21 −0.13 · $21-89 −1.34 · ≥ $89 −0.69.

**Reading.**
- The sector does not rescue E1. Cap-weighted sector ETFs are an even harder bar than SPY (−0.95 vs −0.70), because they are megacap-heavy (XLK = AAPL/MSFT/NVDA).
- Against the small-cap index IWM the trade is mildly positive (+0.40, 7/11 years) but not significant and negative on HOLDOUT.
- The pattern ranks the benchmarks by size: E1 vs matched stocks +1.46 > vs IWM +0.40 > vs SPY −0.70 > vs sector −0.95.
- The E1 edge is real only relative to comparably sized stocks. The gap to every investable index is the size effect of 2013-26 (megacaps beat small/mid), which E1 cannot overcome.
- No market-neutral E1 strategy exists on this data.
