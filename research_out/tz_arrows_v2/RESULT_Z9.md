# TZ_ARROWS_V2 — Z9 (auto procedure, run_auto.py, unchanged since Z4)

**↑ holds out of sample in both eras and on liquid-500, and beyond RS. 2022-26 is carried by 2025-26.**
**↓ has the right sign in both eras and on liquid-500, but it is small in 2013-21.**
Recommendation: Z9 ↑ (user's ✅ needed); ↓ optional — borderline.

Selection 2004-12: |t| ≥ 2.5 (34 atoms vs 1 on shuffled outcome), 24 families (18 ↑ / 6 ↓). Arrow at ±2 (a priori).

| arm | era | share | n | Δ mean | Δ median | win % (vs none) | liquid-500 Δ |
|---|---|---|---|---|---|---|---|
| ↑ | 2004-12 (in-sample) | 7.3 % | 16 054 | +0.64 | +0.53 | 56 (53) | +0.54 |
| ↑ | 2013-21 | 5.3 % | 11 872 | +0.28 | +0.30 | 57 (53) | +0.33 |
| ↑ | 2022-26 | 5.4 % | 6 121 | +0.95 | +0.79 | 58 (49) | +0.78 |
| ↓ | 2013-21 | 9.6 % | 21 313 | −0.21 | −0.24 | 52 (53) | −0.63 |
| ↓ | 2022-26 | 11.0 % | 12 431 | −0.40 | −0.31 | 47 (49) | −0.32 |

↑ by year: 2013-21 7/9 (0.10 0.10 0.63 −0.24 0.60 0.87 0.28 −0.17 0.36); 2022-26 4/5 (0.39 −0.10 0.34 2.13 2.12) — 2022-24 ≈ +0.2.
↓ by year: 2013-21 6/9 negative (2017 +0.07, 2020 +0.09, 2021 +0.77); 2022-26 4/5 (−1.10 −0.30 −0.50 −0.23 +0.13).
Score levels: ↑ side monotone in every era; −4 reverses in 2013-21 (+1.25, n 1 311).

## CHECK_RS (check_rs.py, descriptive, post-hoc)
7 of 24 families contain RS, 8 more are Edge / TOP. ↑ bars are 79-86 % RS-intact vs 42-52 % of the rest.

| ↑ vs none (matched resid) | 2013-21 | 2022-26 |
|---|---|---|
| inside RS = 1 | +0.20 (liq +0.24) | +0.54 (liq +0.62) |
| inside RS = 0 | +0.24 (liq +0.64, n 1 737) | +1.17 (liq +0.78, n 1 257) |
| RS families removed | +0.35 (liq +0.28) | +0.98 (liq +0.69) |
| RS and Edge/TOP removed | n ≈ 600 / 400 only (share ~0 %) — Z9 ↑ is built from RS / Edge / SHAPE marks | |
| RS = 1 alone vs RS = 0 | +0.18 | +0.68 |

Files: run_Z9_auto.out, RESULT_Z9_auto.json, check_rs_Z9.out.
