# AR_038_POISON_PILL_303 — sealed 2026-12-21 (autonomous)

**Question.** After a company files an 8-K Item 3.03 (material modification to the rights of security holders; first in 365 d, merger-completion filings excluded), and in particular one with the item signature of a shareholder-rights-plan (poison pill) adoption (3.03 + 1.01, no debt/equity sale), does its stock, bought at the open after the first session following the filing, under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** A poison pill (and most 3.03 rights modifications: reverse splits, senior preferred designations, charter changes) shifts value from outside holders to entrenched managers or senior claimants and kills the takeover option outsiders had priced; managers adopt it when they know the bid/activist threat and the firm's weakness. Outside holders, who read the governance change as boilerplate, lose to insiders' private benefits and informed sellers. Persists because governance effects are slow, diffuse and low-salience (Gompers-Ishii-Metrick).

**Source.** Malatesta & Walkling (1988) JFE; Ryngaert (1988) JFE 'The effect of poison pill securities on shareholder wealth'; Gompers, Ishii & Metrick (2003) QJE 'Corporate governance and equity prices' (citations from memory)

**Features.** Trigger = filing date of an 8-K (not 8-K/A) with Item 3.03, the first 3.03 on the CIK in the prior 365 calendar days, SIC ≠ 6770, not co-filed with 2.01 or 5.01. Event d = the chain's first bar strictly after the filing date and ≤ filing date + 7 days, Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M); ≤ 1 event per chain per 21 sessions. H1_ALL_303 = all; H2_PILL_LIKE = trigger 8-K also has 1.01 and none of 1.02 / 2.03 / 3.02 (rights-agreement signature).

| arm | side | definition |
|---|---|---|
| H1_ALL_303 | − veto | first-in-365 d 8-K Item 3.03 (no 2.01/5.01 co-filing), event = first liquid session after the filing date → veto |
| H2_PILL_LIKE | − veto | subset of H1 whose 8-K also carries Item 1.01 and none of 1.02/2.03/3.02 = shareholder-rights-plan adoption signature → veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `2af5e2327f3e8bed` · events sha256 `d23df21c6f222ef7` · 2022-26 = vault.
