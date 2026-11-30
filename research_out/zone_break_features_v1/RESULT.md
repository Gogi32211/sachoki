# ZONE_BREAK_FEATURES_V1 — what separates HV-zone breakouts that continue (descriptive discovery, 2026-11-30)

**Breakout definition (causal).**
- Zone = [low, high] of a bar with volume ≥ 3 × avg20, within the last 120 bars.
- All closes since that bar stayed ≤ the zone top, and at least 6 bars passed.
- Breakout = the first close above the top.
- Liquid lake rows: 86,063 breakouts in 2004-26.

**Base: breakouts lose.**

| Window | M (h20 market-excess) | Median | Held above the top after 10 bars |
|---|---|---|---|
| MINE 2004-12 | −0.31 | −0.39 | 60.7 % |
| VERIFY 2013-21 | −0.35 | −0.54 | 61.0 % |
| 2022-26 | −2.36 | −0.87 | 58.4 % |

**Scan.**
- 3,228 features: 2,318 atoms on t and on any of t−5..t−1, plus dense quintiles, zone/bar properties and 🎚.
- 77 pass BH-FDR in MINE, 56 confirm in VERIFY, and 51 pass the years and tickers criteria.
- They collapse into about 6 clusters. Independence was checked with a post-hoc OLS (day-clustered SE) on 16 representatives.

**Independent in both MINE and VERIFY (OLS).**

| Feature | MINE | VERIFY | 2022-26 | Reading |
|---|---|---|---|---|
| zone width top 20 % (> 11.5 % of price) | −0.69 (t −3.3) | −0.83 (t −2.3) | −2.93 | VETO |
| price ≥ $89 | −0.84 (t −3.1) | −1.79 (t −3.6) | −4.75 | VETO |
| close > 2.7 % above the zone top (top 20 %) | −0.22 (ns) | −1.16 (t −3.0) | −4.16 | VETO (from 2013) |
| ATR quintile 5 | −0.79 (t −2.8) | −0.73 (t −1.3) | −3.52 | VETO (weak in VERIFY) |
| ret20 quintile 5 | −0.22 | −0.48 (t −2.5) | −0.65 | weak VETO |
| PHYS S3U on the break bar | +0.51 (t 3.0) | +0.52 (t 2.5) | +1.17 | BOOSTER, all 3 windows |
| CONSO (consolidation) on the bar | +1.00 (t 1.5) | +2.29 (t 2.3) | +5.41 | BOOSTER (MINE weak) |

- Univariate, the cleanest split is CONSO: with it M is +0.15 (2004-21) and +0.02 (2022-26); without it, −1.44 and −4.35.
- Even the good groups are only about market-neutral (median about 0). The value of the scan is mostly avoidance.

**Unstable or era-bound.**
- close above the prior body (close_suffix A): +1.7 / +1.2, but −4.3 in 2022-26.
- v2 BUY: the sign flips between univariate and multivariate.
- UDN★ in the 5 bars before: only 2022-26 (+3.9).
- GOG G1P: +1.0 / +0.5, then −4.9.

**Caveats.**
- 2022-26 magnitudes are tail-heavy: volatile small caps, with medians −4 to −6 in the bad cells.
- The OLS is post-hoc.
- The confirmation path is a sealed forward test of a veto: wide zone ∨ ≥ $89 ∨ extended close.
