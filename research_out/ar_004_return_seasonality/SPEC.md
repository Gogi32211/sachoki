# AR_004_RETURN_SEASONALITY — sealed 2026-11-12 (autonomous)

**Question.** Do liquid stocks whose returns in the same calendar month were highest over the previous 1-5 years (top SEAS decile), bought in the first 5 trading days of that month, out-perform the rest of the eligible universe over the Book 60-bar trade — and do the bottom-decile stocks under-perform?

**Mechanism.** Recurring, firm-specific, non-informational demand (fiscal-year earnings/dividend calendars, recurring fund flows, tax and window-dressing trades) pushes the same stocks the same way in the same calendar month each year; those who trade against the recurring flow earn a premium from those who must trade on schedule. It persists because each seasonal flow is small per stock and the signal needs years of history per month (Heston & Sadka 2008; Keloharju, Linnainmaa & Nyberg 2016).

**Source.** Heston & Sadka (2008) JFE 87 "Seasonality in the cross-section of stock returns"; Heston & Sadka (2010) JFQA; Keloharju, Linnainmaa & Nyberg (2016) JF "Return seasonalities"

**Features.** mr(ticker,Y,M) = compounded daily close-to-close return over calendar month M of year Y (≥ 15 daily returns, no seam |ln(1+r)| > 0.69). SEAS(ticker,Y,M) = mean mr(ticker, Y−j, M), j = 1..5, ≥ 2 valid years (earlier years only). Event days = trading days 1-5 of each month (market calendar = dates with ≥ 500 bars). Cross-section on d = Book21 eligibility (close ≥ 8, close·avg_vol_20d ≥ 3 M) with SEAS for month(d); ≥ 200 names; deciles by SEAS (order seas, sym). Same-day ranks only.

| arm | side | definition |
|---|---|---|
| H1_SEAS_HI | + booster | top SEAS decile on trading days 1-5 of the month → booster |
| H2_SEAS_LO | − veto | bottom SEAS decile on trading days 1-5 of the month → veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `f387757e74b4f0d5` · events sha256 `3cbb7f23bdf18594` · 2022-26 = vault.
