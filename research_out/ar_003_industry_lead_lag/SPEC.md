# AR_003_INDUSTRY_LEAD_LAG — sealed 2026-11-07 (autonomous)

**Question.** Do small (bottom-half dollar-volume) stocks of an industry whose large firms led the cross-section of industries over the last 21 days, and which have not yet followed their leaders, out-perform the rest of the eligible universe over the Book 60-bar trade — and do the mirror laggards of the weakest industries under-perform?

**Mechanism.** Information about an industry is priced first in its large, widely followed firms; investors with limited attention (and analysts who neglect small firms) update the small members late, so the small firm's price catches up to the leaders' move over the following weeks (Hou 2007). The late updaters trade at stale prices against the informed; it persists because small, neglected stocks are costly to arbitrage.

**Source.** Hou (2007) 'Industry information diffusion and the lead-lag effect in stock returns', RFS 20(4); Hong, Torous & Valkanov (2007) 'Do industries lead stock markets?'

**Features.** Industry = 2-digit SIC of the chain (67xx, 99xx excluded). r21 = 21-bar return per chain on the close of d (22 consecutive bars, no seam |ln(1+r)|>0.69). Liquid = close ≥ 8 and close·avg_vol_20d ≥ 3 M. Per (d, industry) with ≥ 10 liquid members: leaders = top 30 % by dollar volume (order dv desc, sym), followers = bottom 50 %; L21 = equal mean r21 of leaders. Industries (≥ 20 per day) ranked by L21 into quintiles (order L21, sic2). Same-day ranks only.

| arm | side | definition |
|---|---|---|
| H1_LAG_UP | + booster | follower in a top-quintile-L21 industry with own r21 < L21 (not yet followed up) → booster |
| H2_LAG_DOWN | − veto | follower in a bottom-quintile-L21 industry with own r21 > L21 (not yet followed down) → veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `2517d6bc24f07d2a` · events sha256 `bfeaffc5c7904bb9` · 2022-26 = vault.
