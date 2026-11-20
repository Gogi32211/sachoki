# AR_007_TAX_LOSS_JANUARY_REBOUND — sealed 2026-11-20 (autonomous)

**Question.** Do liquid stocks in the bottom decile of tax-year return (YTD loss on December days from the 15th; completed prior-year loss on the first 3 January sessions), bought next open, out-perform the date × price-band × ATR-matched rest of the eligible universe over the Book 60-bar trade?

**Mechanism.** Taxable investors sell year-to-date losers in the second half of December to realise capital losses regardless of value; the liquidity providers who absorb that calendar-forced selling are paid by the rebound once the pressure ends around the turn of the year (Roll 1983; Grinblatt & Moskowitz 2004; Ivkovic, Poterba & Weisbenner 2005). It persists because the tax deadline is fixed, the selling is non-informational, and absorbing it means holding ugly small losers over year-end.

**Source.** Roll (1983) 'Vas ist das? The turn-of-the-year effect and the return premia of small firms'; Reinganum (1983) JFE; Grinblatt & Moskowitz (2004) JFE 'Predicting stock price movements from past returns: the role of consistency and tax-loss selling'; Ivkovic, Poterba & Weisbenner (2005) AER

**Features.** YE(ticker,Y) = close on the ticker's last bar of calendar year Y, valid only if that bar is in the last 5 market sessions of Y (market calendar = dates with ≥ 500 bars). December days (calendar day ≥ 15): TYR = close(d)/YE(Y−1) − 1. January days (market trading days 1-3): TYR = YE(Y−1)/YE(Y−2) − 1. Seam guard: drop chain-year if any daily |ln(1+r)| > 1.1 between the base year-end and d (running count, backward). Cross-section on d = Book21 eligibility (close ≥ 8, close·avg_vol_20d ≥ 3 M), ≥ 200 names, deciles by TYR (order tyr, sym). Same-day ranks only. Dry run: MINE 26,363 events, 124 days, 1,701 tickers, 9 years 2004-12.

| arm | side | definition |
|---|---|---|
| H1_TAXLOSS | + booster | bottom tax-year-return decile on Dec 15-31 and January trading days 1-3 → booster |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `464e3fe0bab42e9e` · events sha256 `96b711ba1bc722b9` · 2022-26 = vault.
