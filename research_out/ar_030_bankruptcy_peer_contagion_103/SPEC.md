# AR_030_BANKRUPTCY_PEER_CONTAGION_103 — sealed 2026-12-14 (autonomous)

**Question.** When a company files an 8-K Item 1.03 (bankruptcy or receivership), do its liquid same-3-digit-SIC peers, bought at the open of the second session after the filing date, under-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** A rival's bankruptcy reveals industry-wide distress (demand, input costs, credit supply) and makes lenders tighten toward the whole industry; holders of the peers, anchored on firm-specific stories, re-price the common shock slowly and lose to informed creditors/short sellers. Lang-Stulz: contagion dominates the competitive market-share gain on average. Persists through limited attention to cross-firm spillovers.

**Source.** Lang & Stulz (1992) JFE 'Contagion and competitive intra-industry effects of bankruptcy announcements'; Jorion & Zhang (2007) JFE 'Good and bad credit contagion' (citations from memory)

**Features.** Trigger t = filing date of an 8-K (not 8-K/A) containing Item 1.03, first 1.03 on the CIK in 365 d, any registrant with a SIC ≠ 6770. Peers = other mapped CIKs with the same first 3 SIC digits (current SIC), without an own 1.03 in [t−365 d, t]. Event d = the peer chain's first bar strictly after t and ≤ t + 7 days; Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M); one event per peer chain per 21 of its own sessions (greedy in time).

| arm | side | definition |
|---|---|---|
| H1_PEER_ALL | − veto | liquid same-SIC3 peer of a first-in-365 d 8-K Item 1.03 bankruptcy filer, event the peer's first session after the filing date, ≤ 1 per peer per 21 sessions → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `642a0ffceb0ee105` · events sha256 `6a77d86e60435859` · 2022-26 = vault.
