# AR_040_PROSPECT_THEORY_VALUE — sealed 2026-12-23 (autonomous)

**Question.** Holding the past 36-month return fixed, does the prospect-theory value TK of a stock's monthly return history rank next-60-bar Book excess: top decile (history looks attractive) under-performs, bottom decile (history looks unattractive) out-performs?

**Mechanism.** Investors represent a stock by the distribution of its past monthly returns and evaluate it with loss aversion and probability weighting. Buyers drawn to attractive histories overpay and lose to arbitrageurs; holders of unattractive histories sell too low to patient buyers. Persists because the representation changes slowly and the trade is slow and needs shorting.

**Source.** Barberis, Mukherjee & Wang (2016) RFS 29, 3068-3107 'Prospect Theory and Stock Returns: An Empirical Test' (web-checked 2026-12-23: https://econpapers.repec.org/RePEc:oup:rfinst:v:29:y:2016:i:11:p:3068-3107.; sign confirmed, 60-month window confirmed). The 36-month window is OUR choice (bars start 2003-09), not verified as a robustness check in the paper; the Tversky-Kahneman 1992 parameters 0.88 / 2.25 / 0.61 / 0.69 are from memory

**Features.** Calendar-month returns per stitched chain minus the equal-weighted mean of chains liquid at the previous month end; the last 36 completed months before the month of d (all required, no |ln(1+r)| > 1.1). Sorted ascending, equal probability 1/36, Tversky-Kahneman value (0.88, loss aversion 2.25) and cumulative probability weights (0.61 gains, 0.69 losses) give TK. Liquid cross-section of the day (close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 500 names): quintiles of the 36-month log return, then TK deciles within each quintile, ties by sym. First events 2006-10-02, so MINE has 7 calendar years (2006 = 3 months). Backward only.

| arm | side | definition |
|---|---|---|
| H1_TK_HIGH | − veto | TK top decile within the day's 36-month-return quintile → veto |
| H2_TK_LOW | + booster | TK bottom decile within the day's 36-month-return quintile → booster |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `880146062b35c2b4` · events sha256 `b13e6f7ca258dafa` · 2022-26 = vault.
