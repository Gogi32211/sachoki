# AR_027_INTRA_INDUSTRY_TRANSFER_OVERREACTION — sealed 2026-12-11 (autonomous)

**Question.** When a regular quarterly reporter has not yet released earnings but ≥ 3 same-SIC3 peers already have, does its market-adjusted return on the peers' release sessions predict a reversal — top quintile (rose with peers' news) under-performs and bottom quintile out-performs the matched opportunity set over the Book 60-bar trade, entered 1-2 weeks before its expected report?

**Mechanism.** Investors extrapolate early announcers' earnings news to not-yet-reported industry peers and over-react; the late announcer's own report corrects it. Traders who bid late peers up (or dump them) on others' news lose to those who wait for the firm's own numbers. It persists because the correction is spread across many small firms around their own, low-salience report dates.

**Source.** Thomas & Zhang (2008) JAR 'Overreaction to intra-industry information transfers?'; Foster (1981) JAE 'Intra-industry information transfers associated with earnings releases' (citations from memory, not web-verified)

**Features.** Releases = 8-K with item 2.02; SIC3 of the CIK (67xx, 99xx, missing excluded). Reference f = 2.02 with no other 2.02 on the CIK in (f, f+45 d]. Trigger d = first chain bar with f+350 < d ≤ f+357 cal. days, no 2.02 on the CIK in [f+300, d], ≥ 3 2.02 in [d−400, d], Book21-eligible. Early announcers = other CIKs, same SIC3, 2.02 in [d−35, d], ≥ 3. TR = Σ over the union of sessions {session(fd_p), +1} ≤ d of own daily return − EW eligible-market return (≥ 2 sessions). pct = share of triggers in the trailing 21 sessions (≤ d) with lower TR (pool ≥ 20). One event per ticker per 60 days.

| arm | side | definition |
|---|---|---|
| H1_TR_HIGH | − veto | late announcer, transfer return pct ≥ 0.8 → veto |
| H2_TR_LOW | + booster | late announcer, transfer return pct < 0.2 → booster |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `195c9d02a786fa6c` · events sha256 `cc1631beca7fd950` · 2022-26 = vault.
