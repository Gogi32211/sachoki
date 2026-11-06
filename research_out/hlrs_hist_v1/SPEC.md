# HLRS_HIST_V1 — ▽△ HL💪🏆 +10%+ on 2004-21: wait ~2 weeks vs buy on the day
▽△ Bottom-Anatomy and HL💪🏆 exist only from 2021-07; features.py rebuilds them for 2003-21 from the 1-minute archive with the
app's own definitions (anatomy_build, anat_hl, signal_engine T/Z). Data contract first: verdict parity 2021-08..12 (≥ 90 % equal,
bottom Jaccard ≥ 0.70) and HL parity on a 1,000-ticker 2022 sample (Jaccard ≥ 0.60). FAIL → STOP.

| test | arm | side |
|---|---|---|
| H1_HL10_LAG | HL💪🏆 +10%+ on t-14..t-12 | + |
| H2_HL10_TODAY | HL💪🏆 +10%+ on t | − |

k = 2, α = 0.025. MINE 2004-12, VERIFY 2013-21 (purged). First test: H1 MINE Δ < +0.25 → STOP; H2 MINE Δ > −0.25 → STOP.
SUPPORTED = verdict_v2 on the claimed side + MINE and VERIFY Δ on that side. Descriptive: lag profile 0-30, buckets, LL, years.
