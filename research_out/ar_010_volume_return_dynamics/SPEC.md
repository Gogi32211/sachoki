# AR_010_VOLUME_RETURN_DYNAMICS — sealed 2026-11-23 (autonomous)

**Question.** Among the day's liquid 5-day losers (bottom decile) traded on abnormally high volume (top tercile of 5-day / prior-60-day volume), do small-$-volume (high information asymmetry) names under-perform and large-$-volume (low asymmetry) names out-perform the rest of the eligible universe over the Book 60-bar trade, with price band and ATR-quintile matched?

**Mechanism.** Volume accompanying a price fall is either liquidity/hedging selling — which reverses, paying the liquidity providers who absorb it — or informed selling — which continues, so the uninformed dip buyers lose to informed sellers. Information asymmetry decides which dominates (Llorente et al. 2002; Campbell-Grossman-Wang 1993); it persists because dip buyers cannot tell the two apart in real time and liquidity provision in opaque names is capital-constrained.

**Source.** Llorente, Michaely, Saar & Wang (2002) RFS 'Dynamic volume-return relation of individual stocks'; Campbell, Grossman & Wang (1993) QJE

**Features.** lr = ln(close_t/close_t-1) per chain, |lr| > 0.69 NULL; r5 = sum of lr over t-4..t (5 clean); abvol5 = mean volume t-4..t / mean volume t-64..t-5 (≥ 55 positive); dv60 = median close·volume over t-59..t. Same-day ranks in the liquid cross-section (close ≥ 8, close·avg_vol_20d ≥ 3 M, ≥ 200 names, ties by sym): loser = r5 decile 1, highvol = abvol5 tercile 3, asymmetry = dv60 tercile. H1_ASYM_VOL_LOSER = loser ∧ highvol ∧ dv60 tercile 1 → veto; H2_LIQUID_VOL_LOSER = loser ∧ highvol ∧ dv60 tercile 3 → booster.

| arm | side | definition |
|---|---|---|
| H1_ASYM_VOL_LOSER | − veto | 5-day loser decile on top-tercile abnormal volume in the smallest $-volume tercile (high asymmetry, informed selling continues) → veto |
| H2_LIQUID_VOL_LOSER | + booster | 5-day loser decile on top-tercile abnormal volume in the largest $-volume tercile (low asymmetry, liquidity selling reverses) → booster |

**Universe.** all  ·  **k** = 2

**Screen (MINE 2004-01-02..2012-12-31).** MINE screen: side·Δ ≥ 0.25 pp, block-bootstrap p ≤ 0.1, ≥ 5/9 years, ≥ 100 days, ≥ 50 tickers, ≥ 300 events; a failed screen = STOP for that arm

**Bar (VERIFY 2013-01-02..2021-12-31).** VERIFY: side·Δ ≥ 0.3 pp, block p ≤ alpha_j (global alpha-investing wealth), MINE sign = VERIFY sign, ≥ 6/9 years, max year share ≤ 0.35, ≥ 200 days, ≥ 100 tickers, Δ without the top-20 tickers and 1/99-trimmed Δ ≥ 0.15 → AUTO_CANDIDATE (forward seal next); else NULL

**Measure.** A2 = Book21 excess vs date × price band × ATR-quintile opportunity set (trail_v2, 60 bars, 15 bp); Δ = mean A2(arm) − mean A2(universe ∖ arm), day sums, stationary block bootstrap (mean block 20 d)

features.py sha256 `952b8f71bc24ad37` · events sha256 `38c073f039c8cecd` · 2022-26 = vault.
