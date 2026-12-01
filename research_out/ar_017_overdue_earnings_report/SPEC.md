# AR_017_OVERDUE_EARNINGS_REPORT — sealed 2026-12-01 (autonomous)

**Question.** When a regular quarterly reporter has still not furnished its earnings release (8-K Item 2.02) about 5 sessions after the date one year after its same-quarter release, does the stock — bought at the next open — under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** Managers release good news on time and delay bad news; a firm that misses its usual reporting date is on average hiding a miss. The absence of an event is not salient, so holders who do not track the calendar lose to informed sellers as the delayed, worse report arrives. It persists through limited attention to non-events and costly shorting.

**Source.** Chambers & Penman (1984) JAR 'Timeliness of reporting and the stock price reaction to earnings announcements'; Kross & Schroeder (1984) JAR; Bagnoli, Kross & Watts (2002) JAR 'The information in management's expected earnings report date: a day late, a penny short' (citation from memory, not web-verified)

**Features.** Earnings releases = original 8-K filings with item 2.02. Reference f = a 2.02 filing with no other 2.02 on the CIK in (f, f+45 d]. Event d = first chain bar with f+372 < d ≤ f+379 calendar days, if no 2.02 filing on the CIK in [f+320, d] and ≥ 3 2.02 filings in [d−400, d] (all filings ≤ d). One event per ticker per 60 days (first). Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M).

| arm | side | definition |
|---|---|---|
| H1_OVERDUE | − veto | regular 2.02 reporter ≈5 sessions past its year-ago same-quarter release date with no release yet → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `8025261b8294a744` · events sha256 `7553230e800615ff` · 2022-26 = vault.
