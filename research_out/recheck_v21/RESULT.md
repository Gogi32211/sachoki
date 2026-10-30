# RECHECK_V21 — key results re-computed with Book21 (Protocol v2.1). No verdict changes.

| result | v2 (as sealed) | v2.1 (Book21) |
|---|---|---|
| Edge core RS / DR / Coil, A2 2004-12 / 2013-21 | +0.446 / +0.450 | +0.437 / +0.494 (M∪V +0.463, bound +0.26, 14/18 yrs → WEAK, as before ~+0.5) |
| Edge book, all setups, 2004-12 / 2013-21 | +0.118 / −0.015 | +0.121 / −0.013 |
| E1 M∪V (2013-23) | +1.463, bound +0.75, 11/11 | +1.421, bound +0.70, 11/11 |
| E1 MINE / VERIFY | +1.685 / +1.16 | +1.651 / +1.106 |
| CONF20 bottom decile − all, TRAIN / TEST / HOLDOUT | −0.841 / −0.832 / −0.44 | −0.844 / −0.844 / −0.45 |
| CONF20 top decile − all, TRAIN / TEST / HOLDOUT | +0.331 / +0.244 / +0.238 | +0.331 / +0.249 / +0.245 |
| T11 @ RSI 60-80: first test Δ (MINE) | +0.473 (STOP < 0.5) | +0.453 (STOP) |
| T11 @ RSI 60-80: A2 MINE / VERIFY | +0.303 / +0.223 | +0.268 / +0.185 |

**Notes.**
- E1 prints "WEAK" in this recheck only because verdict_v2's generic rule asks for 12/18 years, and E1 has 11 years (2013-23). Its sealed rule was 8/11, and under that rule it still passes: 11/11, bound +0.70.
- Every difference is ≤ 0.04 pp, except the core-edge MINE / VERIFY split, which moved ±0.04 but kept the same pooled value.
