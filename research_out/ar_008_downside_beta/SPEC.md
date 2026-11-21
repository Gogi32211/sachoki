# AR_008_DOWNSIDE_BETA — sealed 2026-11-21 (autonomous)

**Question.** Do stocks in the day's top decile of 252-day downside-minus-upside beta (vs the equal-weight liquid market) out-perform, and the bottom decile under-perform, the rest of the eligible universe over the Book 60-bar trade, with total volatility matched by the ATR-quintile cell?

**Mechanism.** Loss-averse investors pay up for stocks that hold up when the market falls and shun those that crash with it; holders of high relative-downside-beta stocks are compensated by crash-averse buyers who overpay for insurance-like names (Ang, Chen & Xing 2006). Persists because it is a priced preference for downside protection, not an error; defined on the ASYMMETRY so it is not the beta level of AR_005.

**Source.** Ang, Chen & Xing (2006) RFS 'Downside risk'; Lettau, Maggiori & Weber (2014) JFE 'Conditional risk premia in currency markets and other asset classes'

**Features.** r = close_t/close_t−1 − 1 per chain, |ln(1+r)| > 0.69 NULL; m_t = same-day EW mean r over liquid names (close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 200 names); over the last 252 bars incl. d: BETA_DN = regr_slope(r, m | m < 0) (≥ 80 pairs), BETA_UP = regr_slope(r, m | m ≥ 0) (≥ 80 pairs); ASYM = BETA_DN − BETA_UP; daily deciles in the liquid cross-section (≥ 200 names, ties by sym). H1_DNBETA_TOP = decile 10 → booster; H2_DNBETA_BOTTOM = decile 1 → veto.

| arm | side | definition |
|---|---|---|
| H1_DNBETA_TOP | + booster | ASYM top decile of the day (crashes with the market more than it rises with it; shunned by loss-averse investors) → booster |
| H2_DNBETA_BOTTOM | − veto | ASYM bottom decile of the day (insurance-like name overpaid by crash-averse investors) → veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `66082e912c7c96bf` · events sha256 `221b76dfdd7629ed` · 2022-26 = vault.
