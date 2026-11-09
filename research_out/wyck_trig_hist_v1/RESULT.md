# WYCK_TRIG_HIST_V1 — 0/2 SUPPORTED: both RANGE_NOT_TRIGGER — seal 60bff40cdb6f176d

tLPS / tEVR rebuilt on 2004-21 (prod function, parity ≥ 0.989, lookahead 0/200). Book60, M = raw − same-day market mean (pp).

| trigger | M 2004-21 | block bound | MINE | VERIFY | years + | vs same-day range bars (MINE / VERIFY) | A2 matched | 2022-26 | verdict |
|---|---|---|---|---|---|---|---|---|---|
| tLPS | +0.21 | +0.08 | +0.26 | +0.18 | 12/18 | +0.03 (+0.19 / **−0.09**) | +0.06 | +0.40 | RANGE_NOT_TRIGGER |
| tEVR | +0.24 | +0.05 | +0.27 | +0.22 | 13/18 | +0.07 (+0.18 / **−0.03**) | +0.09 | +0.54 | RANGE_NOT_TRIGGER |

- Both pass the bare v3 bar out of design (all four eras ≥ 0), but valid-range bars WITHOUT a trigger earn almost the same
  (same-day placebo from the range: +0.18, p99 +0.21/+0.25). The trigger adds ≈ +0.03..+0.07 and nothing in 2013-21.
- Most of the excess is the cheap / volatile factor: < $21 +0.72 / +0.69, $21-89 +0.16 / +0.22, ≥ $89 −0.66 / −0.66; matched to
  band × ATR quintile (A2) only +0.06 / +0.09.
- Raw: tLPS +1.08 % mean / +0.03 median, 50 % up; tEVR +1.00 / +0.27, 51 % up. Median M ≈ −1.0..−1.3 (tail-carried).
- First bar vs continuing state: tLPS fresh +0.14 vs state +0.23; tEVR +0.23 vs +0.26 — no transition effect.
