# HUMP_V1 — explosion vs trend: how fast a run reached +30 % (2026-10-24)

**Origin.** The CAR / MXL / SNDK case study viewed through the formula d/dx ∫ f = f.
- Price is the area A(x).
- Velocity f(x) is the 20-bar quadratic slope of log close.
- Explosions are tall, narrow velocity humps; trends are low, wide ones.
- The hump's shape is only known afterwards. The real-time version is the number of days a v > 0 run needed to reach +30 %.
- Chart: `research_out/calculus_CAR_MXL_SNDK.png`.

**Design.**
- Spec sealed `7cf3f176735c039e`, k = 2. Research only (nothing goes into the Brain).
- Sample: one row per run (5,571 runs; liquid names; book exit vs ATR-matched control).
- Groups: FAST ≤ 10 days, SLOW ≥ 17 days (MINE terciles).

| test (registered side) | MINE | VERIFY (97.5 % CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|
| H1 book adj FAST − SLOW (< 0) | −2.54 | **−5.83 [−10.05, −1.56]** | −1.32 / −9.19 / −5.85 | **PASS** |
| H2 round trip within 120 sessions, FAST − SLOW, ATR-stratified (> 0) | +5.2 pp | **+19.6 pp [+7.7, +30.8]** | +8.6 / +23.2 / +12.5 | **PASS** |

## The ladder (VERIFY, by days to +30 %)

| days | 2-4 | 5-6 | 7-8 | 9-10 | 11-12 | 13-14 | 15-17 | 18-20 | 21-24 | 25-58 |
|---|---|---|---|---|---|---|---|---|---|---|
| book adj | **−9.0** | −3.2 | −2.3 | +0.4 | +0.4 | +0.5 | +1.9 | **+3.3** | **+3.5** | −0.7 |
| round trip ≤ 120 sessions | **77 %** | 66 % | 64 % | 60 % | 52 % | 46 % | 40 % | 33 % | 33 % | 24 % |

**The three cases** reached +30 % in:

| ticker | days | group | what happened |
|---|---|---|---|
| CAR | **4** | fast | fully round-tripped |
| MXL | **11** | middle | |
| SNDK | **24** | slow | the trend |

## Reading
- **A run that gains +30 % in 2-4 days gives it back three times in four** (77 %). Buying it from there loses −9 pp vs control.
- **A run that gets there over 18-24 days keeps going:** +3.3..+3.5 pp, round trip only one in three.
- **Price bands, FAST vs SLOW (VERIFY):**

  | band | FAST | SLOW |
  |---|---|---|
  | $8-21 | −4.6 | +0.2 |
  | $21-89 | −2.1 | +5.1 |
  | $89+ | −4.8 | −0.2 |

- This is the calculus picture made measurable: the *height* of the velocity hump warns, its *width* pays.
- It also agrees with the earlier results:
  - CURVE_V1 A: a convex curve early is late;
  - POSTRUN_V1 H2: a dip-buy after a parabolic peak loses.
- **Caveats:**
  - The median book trade is the −15 % stop in nearly every decile: post-+30 % names are volatile, so the mean lives in the right tail.
  - Very slow runs (25-58 days) turn flat again (−0.7).
  - MINE is the same sign but not significant on its own.

## Status
Research only, per the user. Registry entry `watch_fast_run_explosion` (status research). No gate, no display.
