# AR_039_SALIENCE_THEORY — sealed 2026-12-22 (autonomous)

**Question.** Holding the 21-day return and the maximum daily return (MAX) fixed, does the salience-theory value ST — how much the past month's return is distorted by over-weighting the days that stood out most from the market — rank next-60-bar Book excess: top decile (salient upsides) under-performs, bottom decile (salient downsides) out-performs?

**Mechanism.** Salient thinkers extrapolate a stock's past month but over-weight the days on which it stood out most from the market (Bordalo-Gennaioli-Shleifer). Buyers drawn by salient upsides overpay and lose to slower arbitrageurs/liquidity providers; holders scared by salient downsides sell too low to patient buyers. Persists because the distortion is a perception bias renewed every month, and is strongest where shorting and arbitrage are costly.

**Source.** Cosemans & Frehen (2021) JFE 140, 460-483 'Salience theory and stock prices: Empirical evidence' (existence, ST idea and results web-checked 2026-12-22: https://econpapers.repec.org/RePEc:eee:jfinec:v:140:y:2021:i:2:p:460-483); Bordalo, Gennaioli & Shleifer (2013) 'Salience and asset prices' (https://www.nber.org/papers/w18708.pdf). Exact formula and θ = 0.1, δ = 0.7 are from memory, NOT web-verified

**Features.** Per stitched chain, last 21 bars (d included, span ≤ 45 calendar days, no |ln(1+r)| > 0.69): r = close/prev close − 1; rm = equal-weighted mean r of names liquid on their previous bar (≥ 200 names); salience = |r − rm| / (|r| + |rm| + 0.1); days ranked by salience (1 = most salient, ties earlier day first), weight ω = 0.7^rank normalised to mean 1; ST = mean(ω·r) − mean(r). Liquid cross-section of the day (close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 500 names): quintiles of the 21-day log return, within them quintiles of MAX21, then ST deciles within each of the 25 cells, ties by sym. Backward windows only.

| arm | side | definition |
|---|---|---|
| H1_ST_TOP | − veto | ST top decile within the day's R21 × MAX21 cell (salient upsides → over-priced) → veto |
| H2_ST_BOTTOM | + booster | ST bottom decile within the day's R21 × MAX21 cell (salient downsides → under-priced) → booster |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `eae22824b212fafa` · events sha256 `94f362d680b61c61` · 2022-26 = vault.
