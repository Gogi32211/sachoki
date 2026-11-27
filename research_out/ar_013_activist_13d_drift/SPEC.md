# AR_013_ACTIVIST_13D_DRIFT — sealed 2026-11-27 (autonomous)

**Question.** After an initial Schedule 13D (an investor crossing 5 % with intent to influence) is filed on a company, does the stock — bought at the open of the second session after the filing date — out-perform the matched opportunity set over the Book 60-bar trade, and more so in low-dollar-volume (low-salience) names?

**Mechanism.** An activist 5 % stake signals an intervention (board seats, payouts, a sale) whose value the market prices only partly at filing; holders who sell into the filing-day pop lose to those who hold while the campaign unfolds (Brav-Jiang-Partnoy-Thomas 2008). It persists because campaign outcomes are uncertain and the filing is low-salience, especially for small/mid caps that few analysts follow.

**Source.** Brav, Jiang, Partnoy & Thomas (2008) JF 'Hedge fund activism, corporate governance, and firm performance'; Bebchuk, Brav & Jiang (2015) Columbia LR 'The long-term effects of hedge fund activism'

**Features.** Initial SC 13D filings (no amendments) listed under a CIK, excluding accessions whose filer-agent prefix = the CIK. Qualifying = no other initial 13D on that CIK in the prior 365 calendar days and < 4 in the prior 1095 days. Event d = first chain bar strictly after filingDate and ≤ filingDate + 7 days; Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M). H2 = H1 events in the bottom half of day d's eligible dollar-volume ranking (order by dv, sym).

| arm | side | definition |
|---|---|---|
| H1_13D | + booster | first initial SC 13D on the company in 365 d, event the first session after the filing date → booster |
| H2_13D_LOW | + booster | H1 events in the bottom half of the day's eligible dollar volume (low salience) → booster |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `e24a12e9a6447e10` · events sha256 `40e507b7fbb66568` · 2022-26 = vault.
