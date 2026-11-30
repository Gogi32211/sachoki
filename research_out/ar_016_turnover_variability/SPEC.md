# AR_016_TURNOVER_VARIABILITY — sealed 2026-11-30 (autonomous)

**Question.** On the first trading day of each month, among the day's liquid names, do stocks whose coefficient of variation of the last 12 non-overlapping 21-bar dollar-volume blocks is in the top decile inside their dollar-volume-level quintile under-perform (and bottom-decile names out-perform) the rest of the eligible universe over the Book 60-bar trade, with price band and ATR-quintile matched?

**Mechanism.** Stocks with erratic trading activity are the ones that receive episodic attention spikes: attention-driven buyers pay up during the bursts and lose to steady holders / liquidity providers when the burst fades, while steadily-traded names are held by a stable clientele and not overpriced. Chordia-Subrahmanyam-Anshuman found the CV of trading activity NEGATIVELY priced after controlling for its level — the opposite of a liquidity-risk premium — so it persists as a behavioural overpricing that short constraints protect.

**Source.** Chordia, Subrahmanyam & Anshuman (2001) JFE 'Trading activity and expected stock returns'; Pereira & Zhang (2010) JFQA 'Stock returns and the volatility of liquidity'

**Features.** First trading day of each calendar month only (monthly non-overlapping formation; market calendar = distinct bar dates). Per chain: dv21 = sum(close·volume) over t-20..t (21 positive-volume bars); 12 non-overlapping blocks ending t, t-21, …, t-231; cv12 = sample stddev / mean of the 12 blocks; lvl = their mean. Same-day ranks in the liquid cross-section (close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 200 names, ties by sym): lq = quintile of lvl; cdec = decile of cv12 inside the day's lq. H1_CV_HIGH = cdec 10 → veto; H2_CV_LOW = cdec 1 → booster.

| arm | side | definition |
|---|---|---|
| H1_CV_HIGH | − veto | first session of the month, 12-month CV of 21-bar dollar volume in the top decile inside the day's dollar-volume-level quintile → veto |
| H2_CV_LOW | + booster | first session of the month, 12-month CV of 21-bar dollar volume in the bottom decile inside the day's dollar-volume-level quintile → booster |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `d904bc9940cbc308` · events sha256 `d6d8eca449ca5b74` · 2022-26 = vault.
