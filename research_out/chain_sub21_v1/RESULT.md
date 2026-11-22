# CHAIN_SUB21_V1 — 0/2: NULL (first-test STOP — VERIFY n 48 < 60)

Seal 662c692b7fd0c927 (spec commit 9b8f8b13). Full Book21, good zone-v2 UP breakouts, $8-21 band, cells year × $vol q × ATR q.

| H1 chain <$21 vs good BO <$21 | n | mean Δ | median Δ | block / day bound | drop-top3 | years + |
|---|---|---|---|---|---|---|
| MINE 2004-12 (discovery, seen) | 93 | +4.86 | +2.69 | +1.49 / +0.97 | +3.15 | 7/9 |
| **VERIFY 2013-21 (decides)** | **48** | **+0.95** | **−1.20** | −1.96 / −4.48 | **−2.36** | 6/9 |
| HOLDOUT 2022-26 (descriptive) | 30 | +16.93 | +2.98 | +5.33 / +1.95 | +2.76 | 4/5 |

- First test: VERIFY n 48 < 60 → STOP; H2 (vs spring→BO) not read. Even without the n rule, VERIFY would be NULL: median −1.20, drop-top3 −2.36, bounds < 0.
- Components <$21 VERIFY: spring→BO −0.68, P89→BO −0.55 (both + in MINE) — the MINE band effect did not replicate.
- HOLDOUT +16.9 on 30 events is tail-driven and descriptive only (2022-26 small caps); not evidence.
- All bands VERIFY: chain +0.67, median −1.76, drop-top3 −0.27.
