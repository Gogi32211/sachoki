# AR_026_EXEC_TURNOVER_CLUSTER_502 — sealed 2026-12-10 (autonomous)

**Question.** When a company files its second separate 8-K Item 5.02 (officer/director departure or appointment) within 90 days — a cluster of leadership changes — does the stock, bought at the open of the second session after the filing date, under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** Repeated officer/director changes in a short window signal internal conflict or bad news that insiders see first (executives leave before problems surface). Investors treat each 5.02 as routine boiler-plate and do not aggregate them; holders lose to informed sellers as the cause emerges in later results. Persists through limited attention to non-headline 8-K items and the cost of shorting small names.

**Source.** Mian (2001) JFE 'On the choice and replacement of chief financial officers'; Bushman, Dai & Wang (2010) JFE 'Risk and CEO turnover'; Lerman & Livnat (2010) RAS 'The new Form 8-K disclosures' (citations from memory)

**Features.** 8-K filings with Item 5.02 and without 5.07 (annual-meeting results) or 2.01 (completed acquisition); distinct filing dates per CIK; SIC 6770 / no-SIC excluded. Trigger t = a 5.02 date whose previous distinct 5.02 date on the CIK is ≤ 90 calendar days earlier, and no other trigger on the CIK in the prior 365 days. Event d = first chain bar strictly after t and ≤ t + 7 days; Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M).

| arm | side | definition |
|---|---|---|
| H1_TURMOIL | − veto | second separate 5.02 leadership-change 8-K within 90 days (first such cluster in 365 d), event the first session after the filing date → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `b9a44f50a8363367` · events sha256 `33d2564424a156e7` · 2022-26 = vault.
