# AR_036_FRIDAY_EVENING_8K — sealed 2026-12-20 (autonomous)

**Question.** Among liquid non-earnings 8-K event days, does an 8-K accepted after the close before a weekend or exchange holiday (Friday / pre-holiday evening) predict lower next-60-bar Book excess than the other non-earnings 8-K days?

**Mechanism.** Managers choose when to file; they time bad non-earnings news into the lowest-attention window (after the close before a weekend/holiday) so the first-session reaction is muted. Inattentive holders who do not read the weekend filing keep holding and lose to readers as the news is absorbed over the following weeks. Persists because weekend attention is structurally low and filing time is the manager's free, costless choice.

**Source.** DellaVigna & Pollet (2009) JF 'Investor inattention and Friday earnings announcements'; Niessner (2015) 'Strategic disclosure timing and insider trading'; Michaely, Rubin & Vedrashko (2016) (citations from memory)

**Features.** Sub-universe = Book21-eligible (close ≥ 8, close·avg_vol_20d ≥ 3 M) event days of non-earnings 8-Ks: form '8-K' (no amendments), own CIK, items non-empty and without 2.02, no 2.02 8-K of the CIK accepted in the prior 5 calendar days (backward only); cut by acceptance date, not filingDate; acceptanceDateTime UTC→ET, exact-midnight stamps dropped. Event session d = the first session whose close (16:00 ET) is at or after the acceptance time (pre-open/intraday → that session; after close or non-session date → next session); entry next open. Sessions = dates with ≥ 500 stitched bars ≤ --until (d beyond --until dropped). H1_BREAK = some 8-K on (CIK, d) accepted before d's own calendar date (after the previous session p's close) with p → d gap ≥ 3 calendar days (Friday / pre-holiday evening or weekend); the event is the close of the first post-break session, so the trade measures the delayed drift, not the reaction gap.

| arm | side | definition |
|---|---|---|
| H1_BREAK | − veto | non-earnings 8-K accepted after the close before a weekend / exchange holiday (Friday or pre-holiday evening, or weekend) → under-performance veto vs other non-earnings 8-K days |

**Universe.** non-earnings 8-K event days (__universe__ rows)  ·  **k** = 1

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `6b4fad1c59c7bdee` · events sha256 `1139d37742f35d1f` · 2022-26 = vault.
