# GC_ZONE_UP_V1 — 0/2 NULL (first-test STOP)

Seal 8c64e2d4748e28cc (spec commit b72f0bb2). Run 2026-11-22, full Book21 minus AMD, Book60 market-excess.

| | MINE 2004-12 | **VERIFY 2013-21 (decides)** | HOLDOUT 2022-26 |
|---|---|---|---|
| H1 ARM vs other GCs Δ | −0.35 (median −1.59, 3/8 yrs) | **−0.61** (median −1.08, block bound −1.21, 3/9 yrs, n 7,493) | +0.56 (median −2.60) |
| H2 ARM vs same-distance non-cross days (not read, descriptive) | −0.60 | −0.27 | +0.46 |

- First test: VERIFY H1 −0.61 < +0.19 → STOP; H2 not read (descriptive after stop: −0.27).
- The arm is not selective: 18,442 of ~38k golden crosses (≈ 49 %) come ≤ 25 bars after a zone-v2 UP exit.
- Bands VERIFY: <$21 −1.35, $21-89 −0.21, ≥$89 −0.89; liquid-500 −0.02. Since-buckets 0-10 −0.34, 11-25 −0.34; 26-50 +0.99 VERIFY but MINE −0.61 / HOLDOUT −0.64 (noise).
- All golden crosses vs all bars: MINE −0.73, VERIFY −0.04, HOLDOUT +0.21 — the daily golden cross itself carries no edge.
- AMD's 5 cases (+29 % raw 60 d) were a one-ticker anecdote.
