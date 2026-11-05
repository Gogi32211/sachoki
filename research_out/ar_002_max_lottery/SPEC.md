# AR_002_MAX_LOTTERY — sealed 2026-11-05 (autonomous)

**Question.** Do stocks in the day's top decile of MAX21 (largest single-day return of the last 21 days) under-perform the rest of the eligible universe over the Book 60-bar trade, with total volatility already matched by the ATR-quintile cell?

**Mechanism.** Investors with lottery preferences overpay for stocks that recently showed one extreme up-day; arbitrage against them is costly (shorting, idiosyncratic risk), so the overpricing decays slowly. Because A2 is measured inside the ATR-quintile cell, the test isolates the SHAPE of volatility (one big up-day = positive skew) rather than its level.

**Source.** Bali, Cakici & Whitelaw (2011) 'Maxing out', JFE

**Features.** MAX21 = max over the last 21 bars of close_t/close_t−1 − 1 per ticker chain on the close of d; 22 consecutive bars; windows with any |ln(1+r)| > 0.69 skipped; daily top decile within the liquid cross-section (close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 200 names); same-day ranks only.

| arm | side | definition |
|---|---|---|
| H1_MAX_TOP | − veto | MAX21 top decile of the day (lottery stock) → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `c0adb7c3a0bd102f` · events sha256 `975d9331c12b7222` · 2022-26 = vault.
