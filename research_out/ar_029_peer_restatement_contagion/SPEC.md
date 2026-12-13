# AR_029_PEER_RESTATEMENT_CONTAGION — sealed 2026-12-13 (autonomous)

**Question.** When a company announces a restatement (first 8-K Item 4.02 non-reliance in 365 days), do the OTHER liquid listed firms in its 3-digit SIC industry, bought at the open of the second session after the filing date, under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** A restatement raises doubt about the earnings quality of the whole industry (shared accounting practices, common pressures). Investors re-price peers only gradually, as doubt is resolved through peers' own later disclosures; holders of peers lose to faster informed sellers. Persists through limited attention to industry-level spillovers of a firm-specific filing.

**Source.** Gleason, Jenkins & Johnson (2008) The Accounting Review 'The contagion effects of accounting restatements'; Xu, Najand & Ziegenfuss (2006) (citations from memory)

**Features.** Restatement trigger t = filingDate of an 8-K (not /A) with Item 4.02, first 4.02 on the CIK in the prior 365 calendar days; SIC 6770 / no-SIC excluded. Peers = every other mapped CIK with the same first 3 SIC digits (current SIC, static caveat); a peer that itself filed 4.02 within ±7 days is dropped. Peer event d = the peer chain's first bar strictly after t and ≤ t + 7 days, Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M). One event per peer chain per 21 of its own sessions (greedy in time).

| arm | side | definition |
|---|---|---|
| H1_PEER_ALL | − veto | liquid same-SIC3 peers of a first-in-365 d 8-K 4.02 restater, event the first session after the restater's filing date (≤ 1 per peer per 21 sessions) → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `5ac6d5738504e18e` · events sha256 `1202e25c7a8f8c5d` · 2022-26 = vault.
