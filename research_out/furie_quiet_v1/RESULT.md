# FURIE_QUIET_V1 — 0/2 STOP (seal 429d1cf2aa7cf017)

**Verdict.** The R² dynamics carry no edge. QUIET (short-scale noise inside a structured 64) is a 1-bar flicker and slightly negative. ORDER (fast noise → order on 12 bars) is NOT a veto.

| arm | MINE | VERIFY | HOLDOUT | CC (M/V/H) | years with sign | block bound | verdict |
|---|---|---|---|---|---|---|---|
| H1 QUIET first bar (+) | −0.14 | −0.32 | −1.25 | −0.10 / −0.38 / −1.32 | 9/18 | −0.94 | STOP |
| H2 ORDER (−) | +0.08 | +0.07 | +0.13 | — | 6/18 (on the − side) | +0.20 | STOP (wrong side) |

H1 has 1,642 events in MINE+VERIFY, on 1,233 days across 1,314 tickers. H2 has 92,733 events. AMD, CAR and NVCT are excluded.

**Dynamics (descriptive).**
- **QUIET is a flicker.** The median run is 1 bar and only 2 % of runs last 5 bars or more. The stale state therefore has n ≈ 20, which is not readable.
- **Rarity.** QUIET covers 0.06 % of bars (~800 a year). R²12 ≥ 80 is ordinary (60 % of bars), because 12 bars are easy to fit.
- **Source.**
  - Collapsed from structure (R²12 ≥ 60 in the prior 10 bars): −0.33 / −0.27 / −1.36. This is 95 % of events.
  - Always noise: n 38 / 44 / 20, not readable.
- **Development.**
  - Order returning at t+1..t+5 (R²12 ≥ 40): −1.11 → −0.04 in MINE, −0.29..−1.29 in VERIFY.
  - The WAKE entry (first R²12 ≥ 40 within 10 bars): −0.19 / −0.30 / −1.21.
  - Never positive.
- **H2 split by direction of the new order.**
  - Down-order (s12 < 0): +0.33 / +0.26 / +0.19.
  - Up-order (s12 > 0): −0.14 / −0.12 / +0.09.
  - This is the fade-strength law again, ≤ 0.35 pp.
- **Coil base.** QUIET inside a ≤ 35 % 25-bar base gives −0.09 / −0.40 / −1.09. At the base floor it gives −0.10 / −0.01 / −0.45. It adds nothing to compression.
- **By SPY regime (H1).** SPY↑ calm +0.25 / +0.20 / −0.55. SPY↓ volatile −1.04 / −0.71 / −2.41.
- **By price band (H1).** <$21 −1.47 / −2.07 / −3.24 is the worst; 21-89 is +0.38 / +0.77 / −0.77.
- **By year (H1).** Noisy, ±2-3 pp per year on ~70 events a year. Bear years: 2008 −0.57, 2011 +1.67, 2015 +2.16, 2016 −1.98, 2018 −0.74, 2020 −3.12, 2022 −0.79.

**Lesson.** Every FURIE quantity has now been tested: the arrows (EMA-slope family), σ (distance-from-EMA family) and R² (order vs noise). None of them carries an edge; only the fade-strength tilt of ≤ 0.35 pp remains. FURIE is CLOSED with 6 nulls (X4, EMA_X, PARABOLA, U64, ALIGN4, QUIET).
