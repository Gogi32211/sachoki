# AR_021_RESTATEMENT_AUDITOR_8K — sealed 2026-12-05 (autonomous)

**Question.** After a non-SPAC company files its first 8-K in a year announcing non-reliance on prior financial statements (Item 4.02, restatement) or a change of its certifying accountant (Item 4.01), does the stock — bought at the open of the second session after the filing date — under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** Both items reveal accounting trouble in a terse, low-salience 8-K. The first-day move prices the headline, but the follow-on (SEC inquiry, class action, officer exits, covenant breaches, qualified opinions, late filings) arrives over weeks; holders anchored on prior earnings and those who don't read boiler-plate items lose to informed sellers. Persists because shorting small troubled firms is costly and attention is limited.

**Source.** Palmrose, Richardson & Scholz (2004) JAE 'Determinants of market reactions to restatement announcements'; Hennes, Leone & Miller (2008) TAR; Shu (2000) JAE 'Auditor resignations: clientele effects and legal liability'; Whisenant, Sankaraguruswamy & Raghunandan (2003) JAR

**Features.** 8-K filings whose items field contains 4.02 (H1) or 4.01 (H2), listed under a CIK whose current SIC is not 6770 (blank check) and not missing. Qualifying = first such item on the CIK in the prior 365 calendar days (same-day duplicates = one). Event d = first stitched-chain bar strictly after filingDate and ≤ filingDate + 7 days, Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M). Item numbering starts 2004-08-23.

| arm | side | definition |
|---|---|---|
| H1_RESTATE | − veto | first 8-K Item 4.02 (non-reliance / restatement) in 365 d, event the first session after the filing date → veto |
| H2_AUDITOR | − veto | first 8-K Item 4.01 (change in certifying accountant) in 365 d, event the first session after the filing date → veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `377a65f06ee13a46` · events sha256 `faadecfb324755bc` · 2022-26 = vault.
