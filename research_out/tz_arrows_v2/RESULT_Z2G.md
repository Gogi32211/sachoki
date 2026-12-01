# TZ_ARROWS_V2 — Z2G (auto procedure, run_auto.py, unchanged since Z4)

**↑ holds out of sample in both eras, also on liquid-500 and beyond RS / Edge. ↓ holds on the mean but NOT on liquid-500.**
Recommendation: Z2G ↑ only (needs the user's ✅ before it goes into the app).

Selection 2004-12: |t| ≥ 2.5 (82 atoms vs 0 on shuffled outcome; even |t| ≥ 4: 4 vs 0), 52 families (33 ↑ / 19 ↓). Arrow at ±2 (a priori).

| arm | era | share | n | Δ mean | Δ median | win % (vs none) | liquid-500 Δ |
|---|---|---|---|---|---|---|---|
| ↑ | 2004-12 (in-sample) | 33.7 % | 169 108 | +0.51 | +0.47 | 55 (53) | +0.43 |
| ↑ | 2013-21 | 28.9 % | 154 702 | +0.41 | +0.35 | 57 (53) | +0.37 |
| ↑ | 2022-26 | 27.8 % | 81 399 | +0.83 | +0.59 | 54 (50) | +0.45 |
| ↓ | 2013-21 | 10.9 % | 58 592 | −0.38 | −0.44 | 50 (53) | −0.03 |
| ↓ | 2022-26 | 10.6 % | 30 917 | −0.90 | −0.56 | 47 (50) | +0.13 |

↑ by year: 2013-21 7/9 positive (2014 −0.13, 2016 −0.10); 2022-26 5/5 (0.23 · 0.66 · 1.04 · 1.36 · 0.88).
↓ by year: 2013-21 9/9 negative; 2022 +0.03, 2023-26 negative — but liquid-500 ≈ 0 / wrong sign in both test eras.
Score levels monotone in every era (2022-26 resid: −4 −3.39 · −2 −0.38 · 0 −0.34 · +2 +0.51 · +3 +0.64 · +4 +1.08).

## CHECK_RS (check_rs.py, descriptive, run after seeing the result): is ↑ just RS / Edge re-expressed?
11 of 52 families contain RS (🏆 / C:rs), 12 more are Edge / TOP fires. ↑ bars are 64-72 % RS-intact vs 24-31 % of the rest.

| test (↑ vs none, matched resid) | 2013-21 | 2022-26 |
|---|---|---|
| inside RS = 1 | +0.31 (liq +0.29) | +0.53 (liq +0.33) |
| inside RS = 0 | +0.35 (liq +0.45) | +0.83 (liq +0.42) |
| RS families removed from the score | +0.28 (liq +0.34) | +0.69 (liq +0.42) |
| RS and Edge/TOP families removed (↑ share 7-8 %) | +0.28 (liq +0.33) | +0.57 (liq +0.50) |
| RS = 1 alone vs RS = 0 (reference) | +0.32 | +0.76 |

→ ↑ adds on top of RS in both RS states and survives with RS and Edge families removed. Caveat: many atoms (SHAPE, v4, TOP·58,
Edge prod) were designed on 2022-26 data, so 2013-21 is the clean test (+0.41 / +0.35, liquid +0.37); 2022-26 is supporting.

Files: run_Z2G_auto.out, RESULT_Z2G_auto.json, check_rs.py, check_rs_Z2G.out.
