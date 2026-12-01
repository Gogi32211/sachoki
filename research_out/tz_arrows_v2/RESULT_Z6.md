# TZ_ARROWS_V2 · Z6 (2026-12-02) — ↑ holds out of sample; ↓ holds 2013-21 but fades 2024-26

Rules fixed before the test eras: ATR × band matched residual; candidates = 3,441 atom-windows; selection on 2004-12 only.
- BH-FDR 5 % selected 0 (too many tests for ~2,000 days); diagnostic: |t| ≥ 2.5 → 33 real vs 1 shuffled, |t| ≥ 3 → 5 vs 0 (raw ≈ matched).
  → threshold |t| ≥ 2.5, calibrated on the 2004-12 shuffle only (~3 % false). 33 atoms → 25 families (Jaccard ≥ 0.6; ↑ 14 / ↓ 11).
- Arrow rule a priori: ↑ score ≥ +2 (≈ 25 % of Z6), ↓ score ≤ −2 (≈ 4-5 %).

| matched Δ vs no-arrow Z6 | 2013-21 mean / median · win | 2022-26 mean / median · win | liquid 13-21 / 22-26 | years Δ > 0 (↑) / < 0 (↓) |
|---|---|---|---|---|
| ↑ | **+0.26 / +0.36** · 55 % vs 53 % | **+0.63 / +0.35** · 54 % vs 49 % | +0.41 / +0.11 | 2013-21 6/9 · 2022-26 5/5 |
| ↓ | **−0.25 / −0.38** · 50 % vs 53 % | −0.04 / −0.34 · 47 % vs 49 % | −0.43 / +1.24 (n 425) | 2013-21 8/9 · 2022-23 neg, 2024-26 pos |

Score dose-response (matched resid): 2013-21  −2 −0.44 · −1 −0.25 · 0 −0.04 · +1 +0.10 · +2 +0.09 · +3 +0.31 · +4 +0.29;
2022-26  −2 −0.30 · −1 −0.13 · 0 −0.31 · +1 +0.06 · +2 +0.36 · +3 +0.22 · +4 +0.77. Extreme −3/−4 reverse to positive (n 172-1,053).
Families ↑: 🏛 E RD✗, weekly below MA200, BUY ≥ 80, SOW→RD, RS-ovd, TOP·58 flp/s dr, W2 ↑↓▼, 🎬2·RSI, CCI↓ …
Families ↓: SHAPE 📍🧱⛔🎯🔁 / 🧱🎯🔁, PNT↑q3, 🏛 B ~↓U, 15m/1H 🟦, L2, T1G, shape_mth_up (+ 2 Fourier tokens of a closed-null family).
Second-look caveat: the |t| threshold was set after the BH run, using only 2004-12 + shuffle. Forward test still decides.
