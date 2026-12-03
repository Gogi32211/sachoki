# AR_019_UNDERWRITTEN_SEO_424B — sealed 2026-12-03 (autonomous)

**Question.** After a seasoned non-financial company files its first public-offering prospectus in a year (424B1/424B4 underwritten, or 424B5 shelf take-down), does the stock — bought at the open of the second session after the filing date — under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** Managers raise external capital when they believe the stock is over-valued (market timing); buyers of the issue and holders who under-react to the issuance signal lose to the insiders/underwriters as the private information comes out over the following months. Persists because shorting into an offering is restricted (Rule 105), the issue is placed with the underwriter's clients, and the low-salience prospectus supplement does not move attention.

**Source.** Loughran & Ritter (1995) JF 'The new issues puzzle'; Spiess & Affleck-Graves (1995) JFE; Bradshaw, Richardson & Sloan (2006) JAE 'The relation between corporate financing activities, analysts' forecasts and stock returns'; counter: Lyandres-Sun-Zhang (2008) RFS investment factor

**Features.** Final offering prospectuses 424B1 / 424B4 / 424B5 listed under a CIK whose current SIC is outside 6000-6799 (financials excluded; no-SIC excluded). Qualifying = no other such prospectus on the CIK in the prior 365 calendar days (same-day duplicates = one). Seasoned = chain has ≥ 60 bars before d (excludes IPO prospectuses). Event d = first chain bar strictly after filingDate, ≤ filingDate + 7 days, Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M). Equity vs debt vs secondary not separable from metadata (accepted dilution).

| arm | side | definition |
|---|---|---|
| H1_SEO | − veto | first seasoned public-offering prospectus (424B1/B4/B5) of a non-financial firm in 365 d, event the first session after the filing date → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `dc48ac082a4b2c9e` · events sha256 `add8e1984f69de41` · 2022-26 = vault.
