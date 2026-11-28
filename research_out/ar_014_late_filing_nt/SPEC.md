# AR_014_LATE_FILING_NT — sealed 2026-11-28 (autonomous)

**Question.** After a company files its first late-filing notice in a year (NT 10-K / NT 10-Q, Rule 12b-25), does the stock — bought at the open of the second session after the filing date — under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** A firm that cannot file its periodic report on time is usually signalling accounting trouble (restatement, auditor dispute, weak controls). The notice is a terse, low-salience form; investors under-react, and holders who do not read it lose to informed sellers as the bad news (restatement, delisting notice, going-concern opinion) arrives over the following weeks. It persists because shorting troubled small caps is costly.

**Source.** Alford, Jones & Zmijewski (1994) JAE 'Extensions and violations of the statutory SEC Form 10-K filing requirements'; Bartov & Konchitchki (2017) Accounting Horizons 'SEC filings, regulatory deadlines, and capital market consequences'

**Features.** Original Rule 12b-25 notices (NT 10-K/10-KSB/10-Q/10-QSB, no amendments) listed under a CIK. Qualifying = no other such notice on the CIK in the prior 365 calendar days (same-day duplicates = one event). Event d = first chain bar strictly after filingDate and ≤ filingDate + 7 days; Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M).

| arm | side | definition |
|---|---|---|
| H1_NT | − veto | first late-filing notice on the company in 365 d, event the first session after the filing date → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `9279b23525490e1d` · events sha256 `654e89a125f6fffe` · 2022-26 = vault.
