# AR_025_CONTRACT_TERMINATION_102 — sealed 2026-12-09 (autonomous)

**Question.** After a company files its first 8-K in a year reporting the termination of a material definitive agreement (Item 1.02) that is NOT a refinancing (no Item 1.01 or 2.03 in the same 8-K), does the stock — bought at the open of the second session after the filing date — under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** Loss of a material contract (customer, supplier, licence, partnership) is disclosed in a boiler-plate 8-K item rather than a headline; attention-limited holders under-react to economic-link news and the revenue loss is priced only when it shows in the next quarter's results and guidance. Holders lose to informed sellers; persists through limited attention and the low salience of non-earnings 8-K items.

**Source.** Cohen & Frazzini (2008) JF 'Economic links and predictable returns'; Lerman & Livnat (2010) RAS 'The new Form 8-K disclosures' (citations from memory, not web-verified)

**Features.** 8-K filings whose items field contains 1.02 (termination of a material definitive agreement) and contains neither 1.01 (new agreement) nor 2.03 (new financial obligation) — the excluded co-filings are mostly credit-facility refinancings — under a CIK whose current SIC is not 6770 and not missing. H1_TERMINATE = first such 8-K on the CIK in the prior 365 calendar days. Event d = first stitched-chain bar strictly after filingDate and ≤ filingDate + 7 days, Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M). Item numbering starts 2004-08-23.

| arm | side | definition |
|---|---|---|
| H1_TERMINATE | − veto | first non-refinancing 8-K Item 1.02 in 365 d, event the first session after the filing date → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `ebc7b3caef81811f` · events sha256 `c011114837a00e87` · 2022-26 = vault.
