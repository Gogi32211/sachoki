# AR_001_OVERNIGHT_INTRADAY_TUG — sealed 2026-11-05 (autonomous)

**Question.** Does the 20-day overnight-minus-intraday return split (tug of war) rank next-60-bar Book excess: top decile (overnight up, intraday down) under-performs, bottom decile out-performs?

**Mechanism.** Overnight moves are set by orders queued for the open (retail, attention, news reaction); intraday moves by institutions trading through the session. A stock pushed up overnight but sold down intraday for weeks is being distributed by the better-informed side to the less-informed one; the reverse (bought intraday, marked down overnight) is accumulation. Clientele flows are slow, so the split should persist.

**Source.** Lou, Polk & Skouras (2019) 'A tug of war: overnight versus intraday expected returns', JFE; Berkman et al. (2012) attention-driven overnight returns

**Features.** TUG = Σ20 ln(open_t/close_t−1) − Σ20 ln(close_t/open_t) per ticker chain on the close of d; 21 consecutive bars; windows with any |component| > 0.5 skipped; daily deciles within the liquid cross-section (close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 200 names). Cross-sectional rank uses only day-d values.

| arm | side | definition |
|---|---|---|
| H1_TUG_TOP | − veto | TUG top decile of the day (overnight-driven, sold intraday) → veto |
| H2_TUG_BOTTOM | + booster | TUG bottom decile of the day (intraday-driven, marked down overnight) → booster |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `6e6920f67a2fffc6` · events sha256 `5827b2690d3c157e` · 2022-26 = vault.
