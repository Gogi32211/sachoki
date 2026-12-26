# AR_043_EARNINGS_DISTRACTION — sealed 2026-12-26 (autonomous)

**Question.** Among equally strong positive earnings reactions, does the next-60-bar Book excess run higher when the report came out on a day crowded with other firms' reports than on a quieter day?

**Mechanism.** Attention is limited: when hundreds of firms report on one day, investors process each report less completely, so the first price move holds less of the news. Distracted holders sell good news too cheaply to attentive buyers and the rest arrives as drift. Persists because reporting seasons stay crowded and attention cannot be scaled.

**Source.** Hirshleifer, Lim & Teoh (2009) JF 64(5) 2289-2325 'Driven to Distraction' (abstract-level web check 2026-12-26, https://econpapers.repec.org/RePEc:bla:jfinan:v:64:y:2009:i:5:p:2289-2325: weaker immediate reaction, stronger drift, stronger after positive surprises)

**Features.** Release = first 8-K item 2.02 of a CIK in 30 days (filingDate). Same-day count = all registrants with a 2.02 8-K that day; crowd percentile = release-weighted rank of the count against the releases of the prior 365 days. Reaction = two-session log return from the close before the first session s0 on/after filingDate to the close of s0+1, minus the equal-weighted liquid market, divided by 60-day daily std times sqrt 2. Universe = liquid events (close >= 8, close x avg_vol_20d >= 3 M) with reaction in the top quintile of the prior 365 days' events. Event day = s0+1, entry next open. First events 2005 (items exist from Aug 2004, 300 days of history needed), so MINE has 8 calendar years.

| arm | side | definition |
|---|---|---|
| H1_CROWDED | + booster | universe event whose release day is in the top third of the release-weighted crowd percentile → booster |

**Universe.** sub-universe: liquid top-quintile positive earnings reactions (__universe__ rows)  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `443fe958b70d1810` · events sha256 `eda388a832adae8e` · 2022-26 = vault.
