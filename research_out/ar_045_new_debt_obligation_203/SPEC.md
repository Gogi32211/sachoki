# AR_045_NEW_DEBT_OBLIGATION_203 — sealed 2026-12-29 (autonomous)

**Question.** After a non-financial company files its first 8-K in a year reporting a new direct financial obligation (Item 2.03: loan, credit facility, notes) without a deal closing, change of control or default the same day, does the stock — bought at the open of the second session after the filing date — under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** Firms borrow when managers' plans are more optimistic than the cash flows turn out to be; the market reads a new loan as lender approval and holds. Those holders lose to sellers who discount external financing as the operating performance disappoints. Persists because the drift is slow and the item is a boiler-plate disclosure.

**Source.** Billett, Flannery & Garfinkel (2006) JFQA 41(4) 733-751 'Are Bank Loans Special?' (abstract checked 2026-12-29: negative abnormal returns over 3 years after the loan, no different from SEOs / public debt; https://ideas.repec.org/a/cup/jfinqa/v41y2006i04p733-751_00.html)

**Features.** 8-K (not 8-K/A) whose items contain 2.03, the first 2.03 on the CIK in the prior 365 calendar days, with no 2.01 / 2.04 / 5.01 on any 8-K of the CIK filed the same day; registrants without SIC or with SIC 6000-6999 excluded. Event d = first stitched-chain bar strictly after filingDate and ≤ filingDate + 7 days, Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M).

| arm | side | definition |
|---|---|---|
| H1_NEW_DEBT | − veto | first 8-K Item 2.03 in 365 d, no same-day 2.01/2.04/5.01, non-financial; event the first session after the filing date → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `5b9ac7acb8074c5d` · events sha256 `643094bf3cde7cc2` · 2022-26 = vault.
