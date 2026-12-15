# INSIDER_OPP_V1 — opportunistic vs routine insiders (sealed 2026-12-15)

## Data contract
- rows.parquet: 2,788,545 liquid-500 rows · 3,017 keys · 0 duplicates · PASS (no WARN).
- Form 4 filings 2006-01 .. 2026-03-31; event on the filing date, Book21 enters next open; symbol = issuer trading symbol on the filing (match 86-98 % by year).
- Insider class for year Y uses only Y-1..Y-3 trade months (known on Jan 1 of Y).
- {"any_buy": 7023, "opp_buy": 1166, "rout_buy": 542, "any_sell": 106828, "opp_sell": 25752, "rout_sell": 28412, "opp_share_of_buys": 0.1676, "opp_share_of_sells": 0.2411}

## Hypotheses (k = 2, α = 0.025)
- H1 (+): opportunistic officer/director buy ≥ $10k. Control: same cell, no officer/director buy filed that day.
- H2 (−): opportunistic sell ≥ $10k. Control: same cell, no sell filed that day.
- Cell = day × ATR quintile × band × r60 tercile.

## First test / bar
Opportunistic share > 85 % → STOP; MINE 2009-15 H1 < +0.25 / H2 > −0.25 → STOP.
SUPPORTED: VERIFY 2016-21 ≥ 0.19 on the claimed side, block bound (mean 20 d) beyond 0, beyond placebo p95. WEAK ≥ 0.10 + day bound. HOLDOUT 2022-26Q1 descriptive.

## Known weakness
~60-90 opportunistic buys a year on liquid-500; the insider family was NULL twice pooled.

## Review (applied before sealing)
No blocker. Class months only from lines filed before Jan 1 of Y; symbol cleaning + per (symbol, year) main-issuer-CIK guard; exact duplicate lines dropped. HOLDOUT events end ~2025-12 (purge to 2026-03-31). MINE H1 n ≈ 440 → SE ≈ 0.57: the first-test bar is weak.
