# AR_023_PIPE_UNREGISTERED_SALE — sealed 2026-12-07 (autonomous)

**Question.** After a non-SPAC company files its first 8-K in a year reporting an unregistered sale of equity securities (Item 3.02, a private placement / PIPE, not acquisition stock), does the stock — bought at the open of the second session after the filing date — under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** PIPE issuers are firms that cannot raise public equity cheaply; the placement is priced at a discount to investors (often hedge funds) who short the stock to lock in the discount, and the resale registration creates a supply overhang. Public holders lose to the placees as hedge-shorting and resale press the price for months; persists because the issuers are small, costly to short and the information is in a boiler-plate item.

**Source.** Hertzel, Lemmon, Linck & Rees (2002) JF 'Long-run performance following private placements of equity'; Brophy, Ouimet & Sialm (2009) RFS 'Hedge funds as investors of last resort?' (citations from memory, not web-verified)

**Features.** 8-K filings whose items field contains 3.02 (unregistered sale of equity securities) and NOT 2.01 (acquisition consideration, AR_022 channel), under a CIK whose current SIC is not 6770 and not missing. H1_PIPE = first such 3.02 on the CIK in the prior 365 calendar days. H2_PIPE_SPA = the subset where the same 8-K also contains 1.01 (securities purchase agreement = negotiated placement), qualifying = first such in 365 d. Event d = first stitched-chain bar strictly after filingDate and ≤ filingDate + 7 days, Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M). Item numbering starts 2004-08-23.

| arm | side | definition |
|---|---|---|
| H1_PIPE | − veto | first 8-K Item 3.02 (not with 2.01) in 365 d, event the first session after the filing date → veto |
| H2_PIPE_SPA | − veto | first 8-K Item 3.02 + 1.01 (purchase agreement, not with 2.01) in 365 d → veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `8a0751cebac5837d` · events sha256 `4d377275958deacc` · 2022-26 = vault.
