# AR_046_INFORMATION_INTENSITY_8K — sealed 2026-12-29 (autonomous)

**Question.** Among US companies that file 10-K/10-Q reports, do stocks with unusually many 8-K filings over the past 365 days (for their $-volume) under-perform, and stocks with unusually few out-perform, the other companies of the same sub-universe over the Book 60-bar trade?

**Mechanism.** Frequent disclosure lowers uncertainty about a firm, so investors accept a lower return; investors who insist on well-documented names pay for that comfort, and holders of rarely-disclosing firms are paid for the estimation risk. It persists because it is a risk premium, not an error that trading removes.

**Source.** Zhao (2017) Management Science 63(5) 1382-1404 'Does Information Intensity Matter for Stock Returns? Evidence from Form 8-K Filings' (ONLY the abstract was read, 2026-12-29: higher 8-K filing frequency → lower future returns and volatility, long-short 4.3 %/yr; https://ideas.repec.org/a/inm/ormnsc/v63y2017i5p1382-1404.html). The formation window, size adjustment and sort of the paper are unknown to us (publisher 403); ours are our own choice, so a failure does not refute the paper's exact version

**Features.** N = number of 8-K filings (not 8-K/A) of the CIK with d−365 ≤ filingDate < d. Within each day's $-volume quintile of the sub-universe the mid-rank of N is taken (all ties share one rank). H1 = mid-rank ≥ 0.80, H2 = mid-rank ≤ 0.20; state arms, every eligible day. Everything is dated strictly before or on d.

| arm | side | definition |
|---|---|---|
| H1_MANY_8K | − veto | top 20 % (mid-rank) of the trailing-365-day 8-K count within the day's $-volume quintile → veto |
| H2_FEW_8K | + booster | bottom 20 % (mid-rank) of the same count → booster |

**Universe.** CIK-mapped chains, SIC known and not 6700-6799 except 6798, a 10-K/10-Q family report in the prior 200 days, first such report ≥ 365 days old, close ≥ 8, close·avg_vol_20d ≥ 3 M (__universe__ rows)  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `a54cd2bfb9200b2f` · events sha256 `cd22a790cd4da550` · 2022-26 = vault.
