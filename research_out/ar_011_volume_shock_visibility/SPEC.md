# AR_011_VOLUME_SHOCK_VISIBILITY — sealed 2026-11-24 (autonomous)

**Question.** Among the day's liquid names on a Friday, do stocks whose last-week volume is in the top decile relative to their prior 10 weeks, while their 5-day price move is no larger than the day's median, out-perform (and bottom-decile volume names under-perform) the rest of the eligible universe over the Book 60-bar trade, with price band and ATR-quintile matched?

**Mechanism.** A volume shock without news-sized price movement raises a stock's visibility; under limited attention and short-sale constraints the newly attracted buyers bid the price up over the following weeks, so holders who sold into the unexplained volume lose to visibility-driven demand (Gervais-Kaniel-Mingelgrin 2001; Miller 1977). Persists because attention is scarce and pessimists cannot short freely; the symmetric low-volume week means fading visibility and a discount.

**Source.** Gervais, Kaniel & Mingelgrin (2001) JF 'The high-volume return premium'; Kaniel, Ozoguz & Starks (2012) JFE international replication

**Features.** Fridays only (weekly non-overlapping formation as in the paper). lr = ln(close_t/close_t-1) per chain, |lr| > 0.69 NULL; r5 = sum of lr over t-4..t (5 clean); vr5 = mean volume t-4..t / mean volume t-54..t-5 (≥ 45 positive). Same-day ranks in the liquid cross-section (close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 200 names, ties by sym): quiet = |r5| ntile(2) = 1; H1_VOL_SHOCK_HIGH = quiet ∧ vr5 decile 10 → booster; H2_VOL_SHOCK_LOW = quiet ∧ vr5 decile 1 → veto.

| arm | side | definition |
|---|---|---|
| H1_VOL_SHOCK_HIGH | + booster | Friday, |5-day return| ≤ day median, 5-day / prior-50-day volume in the top decile → booster (visibility premium) |
| H2_VOL_SHOCK_LOW | − veto | Friday, |5-day return| ≤ day median, 5-day / prior-50-day volume in the bottom decile → veto (low-volume discount) |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `0b306e5440a7e4c4` · events sha256 `71d93118a497bc82` · 2022-26 = vault.
