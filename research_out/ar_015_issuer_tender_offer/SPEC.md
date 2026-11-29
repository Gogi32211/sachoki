# AR_015_ISSUER_TENDER_OFFER — sealed 2026-11-29 (autonomous)

**Question.** After a company files its first issuer tender offer statement in a year (SC TO-I: fixed-price or Dutch-auction self-tender for its own securities), does the stock — bought at the open of the second session after the filing date — out-perform the matched opportunity set over the Book 60-bar trade?

**Mechanism.** A company that tenders for its own shares at a premium is buying what management believes is undervalued, with real cash at stake (a costly, credible signal). Shareholders who tender or sell into the offer lose to holders as the undervaluation corrects; the market under-reacts because offer terms look like a one-off capital event rather than information about value.

**Source.** Lakonishok & Vermaelen (1990) JF 'Anomalous price behavior around repurchase tender offers'; Comment & Jarrell (1991) JF; Peyer & Vermaelen (2009) RFS 'The nature and persistence of buyback anomalies'

**Features.** Original issuer tender offer statements (SC TO-I, pre-2000 SC 13E4; no amendments) listed under a CIK. Qualifying = no other such statement on the CIK in the prior 365 calendar days (same-day duplicates = one event). Event d = first chain bar strictly after filingDate and ≤ filingDate + 7 days; Book21-eligible on d (close ≥ 8, close·avg_vol_20d ≥ 3 M). Option-exchange / odd-lot / convertible tenders on SC TO-I are not separable from metadata and are kept (dilution toward 0).

| arm | side | definition |
|---|---|---|
| H1_TO | + booster | first issuer self-tender statement on the company in 365 d, event the first session after the filing date → booster |

**Universe.** all  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `92c760374a0f5adc` · events sha256 `fa44383aa0e1cd52` · 2022-26 = vault.
