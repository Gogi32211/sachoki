# AR_020_MERGER_ARB_TARGET — sealed 2026-12-04 (autonomous)

**Question.** After a company becomes a takeover target (its first merger proxy PREM14A/DEFM14A, third-party tender SC TO-T, or its SC 14D9 response in a year), does the stock — bought at the open of the second session after the filing date — out-perform the matched opportunity set over the Book 60-bar trade (exit at last close if delisted at deal completion)?

**Mechanism.** Risk arbitrageurs who hold a target after a bid sell insurance against deal failure: long-only holders dump targets on announcement and arbitrage capital is limited, so the deal spread is wider than the failure risk justifies; the arbs earn it from sellers who want out of deal risk (returns like a short put). Persists through limited arb capital and a concave, crash-prone payoff others will not hold.

**Source.** Mitchell & Pulvino (2001) JF 'Characteristics of risk and return in risk arbitrage'; Baker & Savasoglu (2002) JFE 'Limited arbitrage in mergers and acquisitions'; counter: Jetley & Ji (2010) FAJ (spread compression after 2002)

**Features.** Deal-start filings listed under a CIK with a SIC code: PREM14A, DEFM14A (merger proxies), SC TO-T (third-party tender, subject listing), SC 14D9 (target's tender response); exact form match, no amendments. Qualifying = no other of these forms on the CIK in the prior 365 calendar days (same-day duplicates = one). Event d = first chain bar strictly after filingDate, ≤ filingDate + 7 days, Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M). Acquirer stock-issuance proxies (DEFM14A filed by an acquirer) not separable from metadata (accepted dilution). Cash vs stock not separable.

| arm | side | definition |
|---|---|---|
| H1_DEAL | + booster | first merger proxy / third-party tender / 14D-9 on the company in 365 d, event the first session after the filing date → booster |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `45f0318508bc0fd5` · events sha256 `6efea9598ad2b9ea` · 2022-26 = vault.
