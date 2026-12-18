# AR_034_SIGNED_JUMP_VARIATION — sealed 2026-12-18 (autonomous)

**Question.** Holding the 21-session intraday return fixed (day quintile of Σ21 intraday log return), does the relative signed jump variation RSJ = (good − bad realised semivariance)/(total) from 1h bins rank next-60-bar Book excess: top decile (variance from upside jumps = lottery) under-performs, bottom decile (variance from downside jumps) out-performs?

**Mechanism.** Upside intraday jumps make a stock look like a lottery ticket and draw attention-driven retail buying that overprices it; downside-jump variance is crash risk that holders demand a premium for. Lottery buyers lose to arbitrageurs who short slowly (short-sale costs, limits to arbitrage); downside-jump holders are paid for bearing the risk. Persists because the source of variance is invisible on daily bars and skew preference is stable.

**Source.** Bollerslev, Li, Patton & Quaedvlieg (2020) RFS 'Good volatility, bad volatility, and the cross section of stock returns'; Barndorff-Nielsen, Kinnebrock & Shephard (2010) realised semivariance; Amaya, Christoffersen, Jacobs & Vasquez (2015) JFE realised skewness (citations from memory)

**Features.** Per raw symbol and full session day (exactly 7 1h bins spanning 6 h; half-days skipped), intraday bin log returns r1 = ln(c1/o1), r_i = ln(c_i/c_{i-1}) (overnight excluded). RSP = Σ r² [r>0], RSN = Σ r² [r<0]. Over the last 21 valid days (span ≤ 35 calendar days, no day with any |r| > 0.2): RSJ = (ΣRSP − ΣRSN)/(ΣRSP + ΣRSN), ID21 = Σ21 Σ r. Liquid cross-section of the day (stitched close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 200 names): quintiles of ID21, then RSJ deciles within each quintile, ties by sym. Within-day ratios only; backward windows only.

| arm | side | definition |
|---|---|---|
| H1_RSJ_TOP | − veto | RSJ top decile within the day's ID21 quintile (variance from upside jumps = lottery) → veto |
| H2_RSJ_BOTTOM | + booster | RSJ bottom decile within the day's ID21 quintile (variance from downside jumps = crash-risk premium) → booster |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `9978c26bbb7b1072` · events sha256 `9a4d3d5820ddeacf` · 2022-26 = vault.
