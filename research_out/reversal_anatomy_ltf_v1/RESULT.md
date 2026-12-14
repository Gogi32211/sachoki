# REVERSAL_ANATOMY_LTF_V1 — 0/2 NULL: the 4H / 1H / W / M rows and the daily arrows do not change the answer

Seal `792e1902e0df266f` (commit a74f58f0) · add-on to REVERSAL_ANATOMY_V1 (same 556,825 bottom-zone bars, same label, cells,
model) · run once 2026-12-14 (385 s) after a noise rehearsal. Per the spec only a NULL is decisive here — both are NULL.

| test | statistic | 2013-21 (95 % CI) | 2004-12 | 2022-26 | verdict |
|---|---|---|---|---|---|
| **H1** an ↑ arrow on TZ 4H or TZ 1H in t−2 … t vs no arrow | lift | **0.986** (0.951 … 1.025) | 0.954 | 0.929 (0.878 … 0.980) | **NULL — first-test STOP** (needed ≥ 1.10) |
| money of the same pair (descriptive) | M arm − control, pp | −0.20 (−0.54 … +0.13) | +0.10 | +0.03 | — |
| **H2** the 158 TZ columns added to the model | Δ AUC | **+0.0016** (−0.0022 … +0.0054) | — | −0.0005 | **NULL** (needed ≥ +0.02) |

- Rows: arm 167,797, control 27,500 in 2013-21, all inside covered rows (coverage 99.9 %). Reversal rate: arm 17.6 %, control
  18.3 %, base 17.6 %.
- The same pair on ordinary days (placebo): 0.983 — nothing specific to bottoms.
- Model AUC on 2013-21: all REVERSAL_ANATOMY_V1 signals 0.5923 → with the TZ rows 0.5940. Geometry 0.5857 → geometry + TZ rows
  0.5884 (+0.0027, CI −0.003 … +0.009). The noise rehearsal gave +0.0026 between the same two fits — the real difference is inside
  the fit-to-fit noise.
- The TZ columns take 6.1 % of the model's gain, almost all of it the weekly (2.6 %) and monthly (2.2 %) codes (last month = Z2G,
  last week = Z2); the 4H, 1H and daily-arrow columns take 0.4-0.5 % each. Used in-sample, no gain out of sample.

## Every row, one by one (2013-21, covered rows; vs the stated control, same day / location / candle)
| pair | n arm | lift (95 % CI) | money, pp (95 % CI) | 2004-12 lift / money | 2022-26 lift / money |
|---|---|---|---|---|---|
| ↑ on TZ 4H vs no 4H / 1H arrow | 151,798 | 0.991 (0.953 … 1.032) | −0.21 (−0.54 … +0.14) | 0.958 / +0.12 | 0.934 / +0.03 |
| ↑ on TZ 1H vs no arrow | 103,406 | 0.971 (0.932 … 1.012) | −0.29 (−0.67 … +0.12) | 0.942 / +0.05 | 0.909 / +0.05 |
| ↑ only (no ↓) vs no arrow | 145,654 | 0.990 (0.955 … 1.031) | −0.17 (−0.49 … +0.19) | 0.965 / +0.14 | 0.936 / +0.05 |
| ↑ and ↓ both vs no arrow | 22,143 | 0.961 (0.918 … 1.005) | −0.44 (−0.88 … +0.07) | 0.876 / −0.13 | 0.881 / −0.14 |
| ↓ only vs no arrow | 10,052 | 0.975 (0.931 … 1.023) | −0.17 (−0.63 … +0.29) | 0.872 / −0.16 | 0.902 / −0.47 |
| ↓ on TZ 1H vs no arrow | 1,420 | 0.989 (0.868 … 1.117) | −0.89 (−1.84 … −0.02) | 0.922 / −0.06 | 0.963 / +0.05 |
| **daily ↑ arrow on t** vs no daily arrow | 50,356 | **1.035 (1.014 … 1.055)** | +0.18 (−0.02 … +0.39) | 1.057 / +0.30 | 1.043 / +0.15 |
| **daily ↑ arrow in t−2 … t** vs none | 100,954 | **1.040 (1.013 … 1.068)** | +0.20 (−0.03 … +0.46) | 1.039 / +0.17 | 1.052 / +0.37 |
| daily ↓ arrow on t vs no daily arrow | 8,200 | 0.971 (0.932 … 1.010) | +0.11 (−0.27 … +0.55) | 0.909 / −0.55 | 1.020 / −0.34 |
| ↑ on 4H / 1H AND daily ↑ on t vs no arrow anywhere | 43,192 | 1.016 (0.976 … 1.059) | −0.03 (−0.41 … +0.38) | 1.004 / +0.34 | 0.965 / +0.16 |
| most recent week = T code vs Z code | 31,036 | 0.982 (0.948 … 1.018) | +0.06 (−0.24 … +0.40) | 0.986 / −0.15 | 1.003 / −0.29 |
| most recent month = T code vs Z code | 90,071 | 1.002 (0.966 … 1.041) | +0.26 (−0.19 … +0.70) | 0.956 / −0.13 | 1.013 / −0.80 |

- **4H / 1H ↑ arrows:** present in four bottom zones out of five (81 %, vs 29 % of ordinary days) — they say where the price is, and
  they do not say which zone holds. On every window the lift is at or below 1.
- **↓ arrows on 4H / 1H inside a bottom zone** lean negative on all three windows (lift 0.87 … 0.98); small groups, CIs touch 1.
- **The daily ↑ arrow is the one row with the same sign everywhere:** +3.5 … +5.7 % more reversals and +0.15 … +0.37 pp in the three
  windows. It is small, its money CI touches 0, and the shown daily sides were selected on these same returns — it stays what it
  already is: a forward test (Z6↑ Z2G↑ Z9↑↓ T1↑, read 2029).
- **Weekly / monthly code side:** nothing.

## What this closes
REVERSAL_ANATOMY_V1's sentence now holds for the rows the user asked about as well: with the TZ 4H / 1H / W / M rows and the daily
arrows in, the signals still add nothing measurable to bar geometry for telling a real bottom from a failed one. Still not in any
model: prod-only marks without 20-year history (EDGEP, ⚖️, 🧩LS, 🏅, CONF20) — they cannot be tested on 2013-21 at all.

## What the review bought (it mattered)
- Pass 1 found that in 2004-21 every recycled-symbol series (MS, V, DAL, GM, MGM …) had no daily / 4H / 1H arrow in the stores —
  ~44 % of the would-be control of 2013-21 was "no data". The first draft would have compared arrows against missing data. Fixed at
  the source (zone store + intraday history), stores, lake columns and atoms rebuilt, coverage flags added (99.9 % covered).
- It also corrected the exposure statement (the shown arrow sides were chosen with 2013-26 returns → only a NULL is decisive).
- Pass 2: no blocking defect in the fixes. `test_dry.out`: on noise outcomes lift 1.008, placebo 1.003, Δ AUC +0.0026.

No live rule changed.
