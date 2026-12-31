# AR_048_ABNORMAL_DAYTIME_REVERSAL — sealed 2026-12-31 (autonomous)

**Question.** Does a stock whose up-opens were sold down during the day unusually often in the last 21 sessions, compared with its own previous 252 sessions, out-perform over the next Book 60-bar trade?

**Mechanism.** Overnight buying is mostly attention / noise demand, so daytime arbitrageurs learn to sell into every up-open. When they do it unusually often they also sell on days when the overnight move carried real good news, i.e. they over-correct. These daytime sellers lose to holders and to those who buy from them, as the price later recovers. Persists because the arbitrageur cannot tell news from noise at the open and discounts the chance of news.

**Source.** Akbas, Boehmer, Jiang & Koch (2022) JFE 145(3) 850-875 'Overnight returns, daytime reversals, and future stock returns' (https://econpapers.repec.org/RePEc:eee:jfinec:v:145:y:2022:i:3:p:850-875; only abstract fragments read, 2026-12-31). Measure read second-hand in a Thai-market replication (https://so09.tci-thaijo.org/index.php/PMR/article/download/8411/5276/48870): negative reversal = overnight up, daytime down; monthly share of days, standardised by its trailing 12-month average. Search summaries: holds in US and Canada, not in China or the other G7 markets

**Features.** Negative daytime reversal day = open > previous close and close < open. NR21 = share of such days in the last 21 sessions (d included); BASE = the same share over the 252 sessions before those 21; AB_NR = NR21 / BASE. 274 consecutive chain bars needed, BASE > 0, pairs with |ln move| > 0.5 not counted as reversals. Each day, AB_NR deciles among eligible chains (close ≥ 8, close·avg_vol_20d ≥ 3 M), ties by sym, ticker. H1 = top decile. State arm, every eligible day; everything dated ≤ d.

| arm | side | definition |
|---|---|---|
| H1_AB_NR_HIGH | + booster | top decile of the day's abnormal negative-daytime-reversal frequency (21 d share ÷ own prior 252 d share) → booster |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `e0740e7f7028b4d9` · events sha256 `265ff868b2df2881` · 2022-26 = vault.
