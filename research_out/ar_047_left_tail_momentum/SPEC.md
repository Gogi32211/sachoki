# AR_047_LEFT_TAIL_MOMENTUM — sealed 2026-12-30 (autonomous)

**Question.** Among equally volatile stocks, does a stock with an unusually heavy left tail of daily returns over the past year (1st percentile, VaR1) under-perform over the next Book 60-bar trade?

**Mechanism.** Investors treat a stock's big past losses as one-off and underestimate that large losses tend to repeat. Holders and dip-buyers of such stocks overpay and lose to those who sell to them, as further bad news arrives. Persists because the names are costly to short and are held by inattentive retail investors.

**Source.** Atilgan, Bali, Demirtas & Gunaydin (2020) JFE 135(3) 725-753 'Left-tail momentum: Underreaction to bad news, costly arbitrage and equity returns' (https://econpapers.repec.org/RePEc:eee:jfinec:v:135:y:2020:i:3:p:725-753; only summaries read). Measure definition read second-hand in Khasawneh, McMillan & Kambouroudis (2024) IRFA 95, 103333: VaR / ES on the past 250 daily returns; that paper finds the effect in the UK and reports correlation 0.90 between ES5% and idiosyncratic volatility

**Features.** VaR1 = 1st percentile (linear interpolation, between the 3rd and 4th worst day) of the last 250 daily close-to-close returns ending at d, all 250 required; sigma = standard deviation of the same returns. Each day, among eligible chains (close ≥ 8, close·avg_vol_20d ≥ 3 M), sigma deciles, then VaR1 deciles inside each sigma decile (ties by sym, ticker). H1 = most negative VaR1 decile. State arm, every eligible day; everything dated ≤ d.

| arm | side | definition |
|---|---|---|
| H1_LEFT_TAIL | − veto | most negative VaR1 (250 d) decile within the day's 250-d volatility decile → veto |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `3c7d51700fb18d04` · events sha256 `7a2087b3d2e79fef` · 2022-26 = vault.
