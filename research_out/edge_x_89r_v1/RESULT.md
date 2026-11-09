# EDGE_X_89R_V1 — 0/2 NULL (first-test STOP) · seal 9d2fa27ce2182bc3

Setup-equal-weighted Δ vs the same setup (cell setup × year × band × ATRq). Fire file covers 2004-21 only → no HOLDOUT.

| | Δ MINE | Δ VERIFY | Δ 2004-21 | block bound | Coil-Floor | T1-RS-Dip | RTB-Base🏆RS | Atomic🏆RS💎 | verdict |
|---|---|---|---|---|---|---|---|---|---|
| H1 fire + reclaim on t-5..t | −0.14 | −0.08 | −0.11 | −0.42 | +0.02 | −0.66 | +0.16 | +0.03 | NULL (STOP) |
| H2 wait ≤ 10 bars for reclaim (per trade) | −0.16 | −0.09 | −0.13 | −0.43 | −0.18 | −0.21 | −0.25 | +0.13 | NULL (STOP) |

- Policy per fire (wait, skip = 0) vs immediate: Coil-Floor +0.61 → +0.23, T1-RS-Dip +0.29 → +0.07, RTB-Base🏆RS +0.82 → +0.26,
  Atomic🏆RS💎 +0.35 → +0.15 — waiting forfeits 56-76 % of fires and the converted trades are not better.
- T1-RS-Dip with a recent reclaim −0.66 (a dip setup wants weakness; a reclaim means it already bounced).
- The validated edges already carry the timing; the EMA89 reclaim (+0.17 alone) adds nothing on top of them.
