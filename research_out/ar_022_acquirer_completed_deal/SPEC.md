# AR_022_ACQUIRER_COMPLETED_DEAL — sealed 2026-12-06 (autonomous)

**Question.** After a non-SPAC company files its first 8-K in a year reporting the completion of an acquisition or disposition of assets (Item 2.01), does the stock — bought at the open of the second session after the filing date — under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** Acquirers overpay (hubris / empire building) and investors extrapolate the announced synergies; as integration costs, missed targets and goodwill write-downs arrive, holders lose to sellers who discounted the deal. Persists because acquirers are story-driven and the drift is slow relative to arbitrage horizons, and shorting a large firm on a slow drift ties up capital.

**Source.** Loughran & Vijh (1997) JF 'Do long-term shareholders benefit from corporate acquisitions?'; Rau & Vermaelen (1998) JFE 'Glamour, value and the post-acquisition performance of acquiring firms'; Moeller, Schlingemann & Stulz (2005) JF (citations from memory, not web-verified)

**Features.** 8-K filings whose items field contains 2.01 (completion of acquisition or disposition of assets), listed under a CIK whose current SIC is not 6770 (blank check) and not missing. Qualifying = first 2.01 on the CIK in the prior 365 calendar days (same-day duplicates = one). Event d = first stitched-chain bar strictly after filingDate and ≤ filingDate + 7 days, Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M). Item numbering starts 2004-08-23. Dispositions (seller side) are not separable from metadata — accepted dilution.

| arm | side | definition |
|---|---|---|
| H1_COMPLETED | − veto | first 8-K Item 2.01 (completed acquisition/disposition) in 365 d, event the first session after the filing date → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `6a0314d268d6740d` · events sha256 `64fac3ebef0d4790` · 2022-26 = vault.
