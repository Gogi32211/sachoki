# LL_UNDERCUT_V1 — buying the LL undercut (spring) after a wave-1 top: 0/3 (2026-10-27)

**Question (user, after LL_HL_WAVE2_V1 0/5).** Instead of protecting the LL, buy its undercut: after a confirmed 3-3 LL and a confirmed
wave-1 top, the first bar that trades below the LL (top not exceeded first) and closes back above it — same bar (S1) or within 1-3
bars (S2) — stop under the undercut low, Book trail, 60 bars. Same-stop matched control. Seal `e879d04823e17db3`, k = 3, Protocol v2.

| test | VERIFY A_s | MINE | years + | verdict |
|---|---|---|---|---|
| S1 same-bar reclaim (n V 38,081) | **+0.11** [95 % block +0.015, family −0.007] | +0.12 | 13/17 | FAIL (far below +0.5) |
| S2 reclaim in 1-3 bars (n V 26,297) | +0.04 | +0.30 | 11/17 | FAIL |
| S3 undercut − wave-2 early entry | +0.10 | +0.03 | 11/17 | FAIL |

**Descriptive (VERIFY).** S1: stop 1.9 % away, hit 86 %, win 13 %, median −1.8 %; S2: stop 3.6 %, hit 75 %, win 23 %.
70-73 % still trade above the wave-1 top within 60 bars. HH vs LH, price bands and undercut depth all within ±0.25.

**Reading.** The undercut is a hair better than the HL entry (S1 +0.11 in both windows, 13/17 years) but an order of magnitude below
the bar. The undercut low is undercut again in most trades; widening the stop only moves the control with it (LL_HL_WAVE2 post-hoc).
With LL_HL_WAVE2 (0/5), ELLIOTT_MECH (0/4) and WAVE_POS (0/6), the LL → wave-1 → wave-2 structure on 1D bars carries no edge over a
random bar with the same stop. Line closed. Artifacts: `ll_undercut_v1/{spec.json, run.py, run.out, RESULT.json, events.parquet}`.
