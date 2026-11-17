# AR_005_BETTING_AGAINST_BETA — sealed 2026-11-17 (autonomous)

**Question.** Do stocks in the day's top decile of 252-day beta (vs the equal-weight liquid market) under-perform, and the bottom decile out-perform, the rest of the eligible universe over the Book 60-bar trade, with total volatility already matched by the ATR-quintile cell?

**Mechanism.** Leverage-constrained investors (mutual funds, retail, benchmarked managers who cannot borrow) take market exposure by overweighting high-beta stocks instead of levering low-beta ones, so they overpay for high beta and the security market line is too flat; the arbitrageurs who would lever low-beta are themselves funding-constrained, so it persists (Frazzini & Pedersen 2014). Inside A2's ATR-quintile cell the beta spread is mostly the correlation component, which Asness-Frazzini-Gormsen-Pedersen (2020) show carries the effect on its own.

**Source.** Frazzini & Pedersen (2014) JFE 111 'Betting against beta'; Black, Jensen & Scholes (1972); Asness, Frazzini, Gormsen & Pedersen (2020) JFE 'Betting against correlation'

**Features.** r = close_t/close_t−1 − 1 per ticker chain, |ln(1+r)| > 0.69 set NULL; m_t = same-day equal-weight mean r over liquid names (close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 200 names); BETA252 = regr_slope(r, m) over the last 252 bars of the chain including d, ≥ 200 valid pairs; daily deciles within the liquid cross-section (≥ 200 names, ties by sym). H1_BETA_TOP = decile 10 → veto; H2_BETA_BOTTOM = decile 1 → booster.

| arm | side | definition |
|---|---|---|
| H1_BETA_TOP | − veto | BETA252 top decile of the day (high-beta stock overpaid by leverage-constrained investors) → veto |
| H2_BETA_BOTTOM | + booster | BETA252 bottom decile of the day (low-beta stock under-priced) → booster |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `4be92bc4df2b2be3` · events sha256 `2f02a8e0e79c66ac` · 2022-26 = vault.
