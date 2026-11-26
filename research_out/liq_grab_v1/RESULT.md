# LIQ_GRAB_V1 — 1/2: H1 SUPPORTED (era-bound, fragile) · H2 NULL (first-test STOP)

Seal ac9fd3188fca75d8 (commit 541f3160). Overlap with Spring / D+L1 = 0.25 % of MINE key grabs (first test passed).

| test | MINE | VERIFY | pooled 2004-21 | block bound | years + | verdict |
|---|---|---|---|---|---|---|
| H1 key grab (M) | +0.46 | +0.13 | +0.28 | +0.08 | 9/18 | SUPPORTED by the sealed rule (eras 2004-07, 2008-12) |
| H2 grab − touch | +0.18 (< +0.19 STOP) | +0.08 | +0.12 | −0.05 | 12/18 | NULL (first-test STOP) |

What the SUPPORTED rests on (descriptive, all from the sealed run):
- Day-weighted it shrinks: M_daymean +0.08 pooled; VERIFY M_daymean **−0.33**, VERIFY A2 matched −0.02. The VERIFY mean is carried by mass-grab days.
- Mean vs median: M median −1.20; raw median −0.01, up 50.0 % — a tail effect, not a typical-trade effect.
- Bands: <$21 +0.57 · $21-89 +0.39 · **≥ $89 −0.92**.
- Eras: 2004-07 +0.58, 2008-12 +0.33, 2013-17 +0.12 (flat), 2018-21 +0.15 (flat). HOLDOUT 2022-26 +0.47 (day-mean +0.17).
- Top-20 tickers removed +0.28 (not concentration). Grab minus Spring/D+L1 +0.28 (same).
- The level is what matters, not the pierce: key vs non-key — touch +0.16 / −0.31, grab +0.28 / −0.20; touches 1 −0.20 · 2 +0.19 · 3 +0.08 · 4+ +0.49.
- Deeper pierce is worse: grab ≤ 0.5 ATR +0.28 · 0.5-1 ATR +0.04 · > 1 ATR −0.19 (same as the 2026-07 sweep note).

Reading: a ≥ 2×-tested level carries a small, era-bound tilt (first half of the sample); the pierce itself adds nothing
measurable over a plain touch (H2). Nothing changes in Brain / V4 / chart.
