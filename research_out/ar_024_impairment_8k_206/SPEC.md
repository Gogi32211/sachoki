# AR_024_IMPAIRMENT_8K_206 — sealed 2026-12-08 (autonomous)

**Question.** After a company files its first 8-K in a year reporting a material impairment (Item 2.06), does the stock — bought at the open of the second session after the filing date — under-perform the matched opportunity set over the Book 60-bar trade; and more so when the impairment is disclosed outside the earnings release (no Item 2.02 in the same 8-K)?

**Mechanism.** Managers delay write-downs until deterioration can no longer be hidden; a stand-alone 2.06 8-K is a terse, low-salience admission that the asset base (often a past acquisition) earns less than book. Holders anchored on reported earnings lose to informed sellers as guidance and analyst-estimate cuts follow over weeks; persists through limited attention and costly shorting of fallen firms.

**Source.** Francis, Hanna & Vincent (1996) JAR 'Causes and effects of discretionary asset write-offs'; Bartov, Lindahl & Ricks (1998) JAAF post-write-off drift (citations from memory, not web-verified)

**Features.** 8-K filings whose items field contains 2.06 (material impairment) under a CIK whose current SIC is not 6770 and not missing. H1_IMPAIR = first such 2.06 on the CIK in the prior 365 calendar days. H2_IMPAIR_STANDALONE = 8-Ks with 2.06 and NOT 2.02 (outside the earnings release), qualifying = first such in 365 d. Event d = first stitched-chain bar strictly after filingDate and ≤ filingDate + 7 days, Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M). Item numbering starts 2004-08-23.

| arm | side | definition |
|---|---|---|
| H1_IMPAIR | − veto | first 8-K Item 2.06 in 365 d, event the first session after the filing date → veto |
| H2_IMPAIR_STANDALONE | − veto | first 8-K Item 2.06 filed without Item 2.02 (outside earnings) in 365 d → veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `86e48ed7264e2305` · events sha256 `84f3c11eb816d07b` · 2022-26 = vault.
