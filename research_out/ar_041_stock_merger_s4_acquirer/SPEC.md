# AR_041_STOCK_MERGER_S4_ACQUIRER — sealed 2026-12-24 (autonomous)

**Question.** After a listed company registers new shares for a stock-financed merger (form S-4 accompanied by Rule 425 merger communications), does the acquirer's stock, bought at the open after the event close, under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** Over-valued managers pay with stock (Shleifer-Vishny 2003); the S-4 confirms stock as the currency. Holders who anchor on the deal story lose to target holders who receive the shares and sell them, and to arbitrageurs who short the acquirer. Persists because over-valuation corrects slowly and shorting a slow drift ties up capital.

**Source.** Loughran & Vijh (1997) JF; Shleifer & Vishny (2003) JFE (both from memory). Savor & Lu (2009) JF 64, 1061-1097 (search-checked 2026-12-24: https://ideas.repec.org/a/bla/jfinan/v64y2009i3p1061-1097.html): earlier work finds negative long-run returns of stock acquirers, but completed stock bidders do BETTER than failed ones. The S-4 filing date as event is OUR choice, not taken from a paper.

**Features.** Form S-4 (originals only) with ≥ 1 form 425 on the same CIK in the 180 calendar days up to the S-4 date (separates share mergers from debt exchange offers); no other such S-4 on the CIK in the prior 180 days; SIC missing / 6770 excluded, financials kept. Event d = first stitched bar strictly after filingDate and ≤ filingDate + 7 days, ≥ 60 bars of history, close ≥ 8, close·avg_vol_20d ≥ 3 M.

| arm | side | definition |
|---|---|---|
| H1_STOCK_ACQUIRER | − veto | S-4 with a Rule 425 filing in the prior 180 d, none in the prior 180 d, event the first session after the filing date → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `9c2c5b84526a8819` · events sha256 `99e8d08bfebcf364` · 2022-26 = vault.
