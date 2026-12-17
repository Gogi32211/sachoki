# AR_033_NO_NEWS_REVERSAL — sealed 2026-12-17 (autonomous)

**Question.** Does a fresh entry into the daily bottom decile of 5-day return predict next-60-bar Book excess differently when NO issuer filing (8-K/10-Q/10-K/6-K/20-F/40-F) appeared in the prior 7 days (reversal booster) versus WITH a filing (continuation veto)?

**Mechanism.** Drops without public news are liquidity / noise shocks (forced sellers, fund outflows); patient liquidity providers earn the reversal from forced sellers. Drops with hard news are under-reacted: holders who ignore the filing lose to drift traders. Persists through liquidity providers' capital limits and the slow digestion of filings.

**Source.** Chan (2003) JFE 'Stock price reaction to news and no-news: drift and reversal after headlines'; Tetlock (2010) RFS (citations from memory)

**Features.** r5 = close_d / close 5 chain bars back − 1 (5th bar back ≤ 10 calendar days earlier). Cross-section on d = Book21-eligible bars (close ≥ 8, close·avg_vol_20d ≥ 3 M); bottom decile = row_number over (order by r5, sym) ≤ ceil(n/10). Trigger = bottom decile on d and not on the chain's previous bar (fresh entry). news = ≥ 1 filing listed under the company's own CIK with form in {8-K, 8-K/A, 10-Q, 10-Q/A, 10-K, 10-K/A, 10-K405, 10-KSB, 10-QSB, 10-KT, 6-K, 20-F, 40-F} and filingDate in [d − 7 cal days, d]. Chains without a CIK file dropped. H1_NONEWS = trigger without news; H2_NEWS = trigger with news.

| arm | side | definition |
|---|---|---|
| H1_NONEWS | + booster | fresh bottom-decile 5-day loser with no issuer filing in the prior 7 days → reversal booster |
| H2_NEWS | − veto | fresh bottom-decile 5-day loser with an issuer filing in the prior 7 days → continuation veto |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `7d674a2da56a3685` · events sha256 `e0a00590f319df64` · 2022-26 = vault.
