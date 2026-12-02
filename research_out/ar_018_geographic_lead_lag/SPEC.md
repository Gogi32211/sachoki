# AR_018_GEOGRAPHIC_LEAD_LAG — sealed 2026-12-02 (autonomous)

**Question.** When a stock's same-city peers in OTHER industries (2-digit SIC ≠ own) rose (fell) most over the last 21 sessions, does the stock — bought at the next open on a Friday — out-perform (under-perform) the matched opportunity set over the Book 60-bar trade?

**Mechanism.** City-level news (local economy, labour, real estate, local fund flows) hits every firm headquartered there, but analysts and most investors are organised by sector, not geography, so the news is priced first in some local firms and only later in co-located firms of other industries; sector-specialised holders of the laggard trade late against locally informed traders. Persists because the industry structure of coverage is stable.

**Source.** Parsons, Sabbatucci & Titman (2020) RFS 33(10) 'Geographic Lead-Lag Effects'; Pirinsky & Wang (2006) JF 'Does corporate headquarters location matter for stock returns?'; Jin & Li (2020)

**Features.** r21 = 21-session chain return ending at the close of d (no seam > |ln| 0.69). Fridays only. Liquid set = close ≥ 8, close·avg_vol_20d ≥ 3 M, one row per CIK (top $vol). US-state HQ only; SIC 67xx/99xx/missing excluded. G21 = equal mean r21 of same-day liquid firms in the same (city, state) with a different 2-digit SIC, ≥ 5 such peers. Same-day quintiles of G21 (order by G21, sym): H1 = top quintile, H2 = bottom quintile.

| arm | side | definition |
|---|---|---|
| H1_GEO_UP | + booster | top same-day quintile of other-industry city-peer r21 → booster |
| H2_GEO_DOWN | − veto | bottom same-day quintile of other-industry city-peer r21 → veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `675ae943ba30e072` · events sha256 `d650cc68e39c43b3` · 2022-26 = vault.
