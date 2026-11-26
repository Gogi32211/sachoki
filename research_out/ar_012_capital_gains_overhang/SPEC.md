# AR_012_CAPITAL_GAINS_OVERHANG — sealed 2026-11-26 (autonomous)

**Question.** Inside the same day's 12-1-month momentum quintile, do stocks in the top decile of Grinblatt-Han capital-gains overhang (price far above the volume-weighted cost basis) out-perform, and the bottom decile under-perform, the rest of the eligible universe over the Book 60-bar trade, with price band and ATR quintile matched?

**Mechanism.** Disposition investors sell winners too early and hold losers; their selling keeps stocks with large unrealized gains below fundamental value (and their reluctance keeps losers above it), so the gap closes slowly — holders and momentum traders gain at the expense of disposition sellers. Persists because the disposition effect is a stable investor behaviour and the cost basis is unobservable.

**Source.** Grinblatt & Han (2005) JFE 'Prospect theory, mental accounting, and momentum'; Frazzini (2006) JF 'The disposition effect and underreaction to news'; An (2016) RFS

**Features.** Per chain: lr = ln(close_t/close_t-1); |lr| > 0.69 resets the recursion. Turnover proxy V_t = clip(0.008 · volume_t / mean volume t-250..t-1, 0, 0.5) (no share count pre-2010; constant fixed before outcomes). RP_t = (1−V_t)·RP_t-1 + V_t·close_t (Grinblatt-Han). CGO_t = 1 − RP_t-1/close_t. m12 = sum of clean lr t-250..t-21 (≥ 220). Eligible: liquid (close ≥ 8, close·avg_vol_20d ≥ 3 M), ≥ 300 bars since reset, 250 prior volumes. Same-day (≥ 200 names): momentum quintile by (m12, sym); inside each (d, quintile) CGO decile by (CGO, sym). H1_CGO_HIGH = decile 10 → booster; H2_CGO_LOW = decile 1 → veto.

| arm | side | definition |
|---|---|---|
| H1_CGO_HIGH | + booster | top CGO decile inside the day's 12-1 momentum quintile → booster (disposition under-pricing of winners) |
| H2_CGO_LOW | − veto | bottom CGO decile inside the day's 12-1 momentum quintile → veto (disposition over-pricing of losers) |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `8248d1cfb2bdb5ab` · events sha256 `6c65db21c68ca4b5` · 2022-26 = vault.
