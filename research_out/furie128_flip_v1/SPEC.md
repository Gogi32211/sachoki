# FURIE128_FLIP_V1 — sealed 2026-11-09

**Question.** The first bar the FURIE 128 (H1) / 192 (H2) end slope turns ↑ (≥ +0.05) after it was last ↓ (≤ −0.05):
does it beat the same-day market by ≥ +0.19 pp on Book60 (2004-21), and does the *turn* add over a plain bounce of the same
size off the 20-day low? Side + (buy). k = 2, α = 0.025.

**First test.** MINE 2004-12 event-mean M < +0.10 → STOP (final).

**Control.** Same day × price band × ATR quintile × rise-off-20-day-low quintile, bars without a flip of that N on t-10..t.

**Bar.** SUPPORTED = verdict_v3 SUPPORTED on 2004-21 + MINE and VERIFY M > 0 + control Δ ≥ +0.10 in MINE and in VERIFY.
Without the control condition → BOUNCE_NOT_CURVE. WEAK / NULL per verdict_v3. 2022-26 descriptive.

**Data.** Book21 stitched frame; s64/s128 from furie_quiet_v1/data/quiet.parquet; s192 from features.py (same causal fit).
Descriptive: 64 flip, EMA20/EMA34 slope flips, flip-back share, bands, years, eras, SPY regime, top-20 removed, placebo.

Prior: NULL expected (EMA_X, ALIGN4, U64, X4 nulls; the flip comes ~10 bars and ~+11 % after the low = strength-chase).
Nothing in Brain / V4 / chart changes from this study.
