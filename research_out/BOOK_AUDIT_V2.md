# BOOK_AUDIT_V2 — the book under this week's three controls (2026-10-14)

**Question (user).** "Much of what is in the book is doubtful and should be re-checked with the new knowledge." Spec sealed `feb3735f58741905`; VERIFY 2024-01..2026-09-10 read once; **no family score, tier or display changed by this run** — labels for the user.

**What was done.** One long path-simulator on every DB bar (entry next open, 15 % hard stop, trail clip(12·ATR%, 15, 60), 60-bar timer, 15 bps, dollar volume ≥ 3M), so fires and baselines share a simulator. 55 families with ≥ 200 VERIFY fires (380,872 fires). Three baselines: **a** = same-day × ATR-bin mean (the book's xbook); **b** = a minus the regime's own excess (stock EMA50 > EMA200, by year); **c** = b minus the 7-axis ⚖️ count (E removed) × candle quartile × regime × year excess. CIs day-clustered; a at 95 %, b/c at Bonferroni 0.05/110. Labels as sealed: ROBUST (c CI > 0), REGIME-CARRIED (a CI > 0, b not), CLUSTER-CARRIED, WEAK (a CI not > 0). Plus the identification layers re-measured with a (close−low)/ATR quartile in the stratum.

## Headline
1. **The regime and the cluster do NOT carry the book.** Point drops a → b: median **0.04 pp**, 90th percentile 0.29; b → c: median 0.05, q90 0.15. The families that fire almost only in UP regimes (coil_floor, 🧊CF, T1RS/T3RS, 🥇G3, HighBase, DualReclaim, StopVol, RSI-Div — 94–98 % UP) lose ~0.3 pp to the regime baseline, which is exactly the regime's own +0.28; nothing collapses. The sealed REGIME-CARRIED label fired on 20 families mostly because b/c are judged at Bonferroni (0.05/110) while a is at 95 % — a power effect, not a regime effect; the Δ columns are the honest read.
2. **What the 2024-26 window says on its own (baseline a, 95 %):** 28 of 55 families are positive with CI > 0; **27 are flat** on 2024-26 with this simulator — including large ones: Zone-Retest (64k fires, −0.01), Washout (−0.38), RTB-Base (−0.34), P55 (−0.05), QZ-Capit-Rev (+0.31), ZRT🟢 (+0.34), Parabola (+0.18 sig., REGIME label). This is the edge-decay fact already in the book (best edges compress), now with a current window and a uniform simulator. These families' book numbers came from 2021-26 windows that include 2022; they are not refuted here, they are **not confirmed on 2024-26**.
3. **ROBUST at the strictest bar (c, Bonferroni):** coil_floor +5.7, Z11-T11 +3.2, 🎯Cluster +2.3, G3-Abs +2.3, 🎯Confluence≥4 +1.7, 🧊Coil-Floor +1.3, 🎯Confluence≥3 +0.9, HighBase-15mDip +0.8. The user's own confluence family and the coil floor lead the book under every control.
4. **Identification layers with the candle in the stratum:** 🔄+ top decile ×1.50 → **×1.15** (two thirds of it was the candle; a third survives); ▽△ rev+RS ×1.06 → 0.95 **candle-carried** (as ANATOMY_LADDER found); U7-9 / U1-3 null; DN7-9 / DN1-3 ×1.15 survive (a bearish body cross IS a pivot, usually a top); 🟦 ×1.35, 🩵 ×1.23, 🟪 ×1.15 survive — the 15m colours are volume shape, not candle shape.

## Families
| family | n | up% | N4+% | a_xbook | a_lo | b_regime | c_cluster | c_lo | c_hi | Δregime | Δcluster | raw95 | label |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| coil_floor | 1757.00 | 97.32 | 72.62 | 6.27 | 4.84 | 5.96 | 5.73 | 3.74 | 8.75 | 0.31 | 0.23 | True | ROBUST |
| 🧲Z9-HL | 221.00 | 42.53 | 13.12 | 4.17 | -0.60 | 4.43 | 4.40 | -3.00 | 7.44 | -0.26 | 0.03 | False | WEAK |
| g3rl | 241.00 | 74.27 | 41.08 | 3.76 | -1.35 | 3.63 | 3.58 | -6.63 | 15.53 | 0.13 | 0.05 | False | WEAK |
| z1gcrown | 642.00 | 52.65 | 25.39 | 3.33 | -1.05 | 3.42 | 3.34 | -3.12 | 4.62 | -0.09 | 0.09 | False | WEAK |
| Z11-T11 | 431.00 | 53.36 | 42.00 | 3.17 | 1.23 | 3.28 | 3.23 | 0.18 | 6.79 | -0.12 | 0.05 | True | ROBUST |
| 👑Z1G-CROWN | 660.00 | 52.88 | 25.30 | 3.21 | -1.13 | 3.30 | 3.21 | -2.61 | 4.67 | -0.10 | 0.09 | False | WEAK |
| 🥇G3 | 915.00 | 97.60 | 80.11 | 3.16 | 1.26 | 2.93 | 2.72 | -0.93 | 5.37 | 0.23 | 0.21 | True | REGIME-CARRIED |
| 🥇G3A | 694.00 | 97.26 | 79.83 | 3.10 | 1.35 | 2.88 | 2.66 | -0.06 | 5.39 | 0.22 | 0.22 | True | REGIME-CARRIED |
| 🎯T1-RS-Dip | 780.00 | 97.82 | 67.69 | 2.94 | 1.23 | 2.66 | 2.50 | -0.28 | 5.77 | 0.28 | 0.16 | True | REGIME-CARRIED |
| L43-TRIPLE | 803.00 | 57.41 | 48.94 | 2.50 | 1.03 | 2.56 | 2.47 | 0.24 | 5.47 | -0.06 | 0.09 | True | REGIME-CARRIED |
| 🎯Cluster | 7706.00 | 70.49 | 52.49 | 2.43 | 1.78 | 2.36 | 2.30 | 1.12 | 3.44 | 0.07 | 0.07 | True | ROBUST |
| 🧺SEQ-20 | 374.00 | 67.65 | 29.95 | 2.38 | 0.27 | 2.33 | 2.29 | -1.12 | 6.24 | 0.05 | 0.04 | True | REGIME-CARRIED |
| G3-Abs | 2508.00 | 57.85 | 42.46 | 2.25 | 1.13 | 2.29 | 2.27 | 0.56 | 4.25 | -0.04 | 0.02 | True | ROBUST |
| 🪨T1G-NB | 204.00 | 94.12 | 36.76 | 2.39 | -0.32 | 2.22 | 2.14 | -1.83 | 6.75 | 0.17 | 0.08 | False | WEAK |
| 📐RSI-Div🏆RS deep | 414.00 | 94.44 | 50.72 | 2.42 | 0.34 | 2.15 | 2.02 | -1.03 | 6.39 | 0.27 | 0.13 | True | REGIME-CARRIED |
| L43 | 600.00 | 58.17 | 51.67 | 2.06 | 0.36 | 2.12 | 2.01 | -0.89 | 4.57 | -0.06 | 0.11 | True | REGIME-CARRIED |
| 📐RSI-Div | 850.00 | 92.12 | 51.06 | 2.16 | 0.66 | 1.93 | 1.78 | -0.25 | 4.67 | 0.23 | 0.15 | True | REGIME-CARRIED |
| Engulf-Abs-Lⁿ | 403.00 | 44.42 | 62.53 | 1.54 | 0.03 | 1.68 | 1.69 | -1.55 | 4.92 | -0.15 | -0.00 | True | REGIME-CARRIED |
| 🎯Confluence≥4 | 6132.00 | 56.77 | 39.29 | 1.68 | 0.85 | 1.73 | 1.68 | 0.55 | 2.96 | -0.05 | 0.05 | True | ROBUST |
| G3→G3 | 8955.00 | 68.45 | 43.67 | 1.66 | 0.62 | 1.61 | 1.56 | -0.38 | 2.93 | 0.06 | 0.04 | True | REGIME-CARRIED |
| 🔄DualReclaim deep | 304.00 | 96.05 | 63.16 | 2.01 | -0.17 | 1.62 | 1.55 | -1.88 | 5.06 | 0.40 | 0.07 | False | WEAK |
| 🎯T3-RS-Dip | 2785.00 | 98.31 | 81.65 | 1.95 | 0.89 | 1.62 | 1.47 | -0.33 | 3.18 | 0.32 | 0.15 | True | REGIME-CARRIED |
| Spring | 892.00 | 23.65 | 29.71 | 1.11 | -0.07 | 1.39 | 1.45 | -0.58 | 3.34 | -0.28 | -0.06 | False | WEAK |
| 🧊Coil-Floor | 6529.00 | 97.76 | 68.54 | 1.79 | 1.13 | 1.50 | 1.28 | 0.14 | 2.30 | 0.29 | 0.22 | True | ROBUST |
| ⚡G3-Abs | 5953.00 | 63.35 | 51.52 | 1.28 | 0.14 | 1.27 | 1.21 | -0.46 | 2.84 | 0.01 | 0.07 | True | REGIME-CARRIED |
| 🎬StopVol-Deep | 515.00 | 97.86 | 93.20 | 1.69 | 0.10 | 1.31 | 1.16 | -2.04 | 3.73 | 0.39 | 0.14 | True | REGIME-CARRIED |
| G3-gap | 7875.00 | 61.98 | 49.71 | 1.21 | 0.32 | 1.20 | 1.15 | 0.06 | 2.34 | 0.01 | 0.05 | True | REGIME-CARRIED |
| 🌀Engulf-AbsRev | 1494.00 | 96.25 | 52.34 | 1.44 | 0.51 | 1.24 | 1.12 | -0.70 | 2.92 | 0.21 | 0.11 | True | REGIME-CARRIED |
| Engulf-Abs | 546.00 | 44.87 | 62.82 | 0.95 | -0.34 | 1.10 | 1.11 | -0.98 | 3.20 | -0.16 | -0.01 | False | WEAK |
| G3+RL | 1825.00 | 79.40 | 50.19 | 1.33 | -0.35 | 1.17 | 1.10 | -1.66 | 3.27 | 0.15 | 0.08 | False | WEAK |
| g3g3rl | 763.00 | 65.53 | 42.20 | 1.02 | -0.86 | 0.99 | 0.90 | -2.67 | 2.67 | 0.03 | 0.10 | False | WEAK |
| G3→G3→RL | 778.00 | 65.68 | 42.54 | 1.00 | -0.83 | 0.97 | 0.88 | -2.44 | 2.40 | 0.03 | 0.09 | False | WEAK |
| 🎯Confluence≥3 | 16874.00 | 57.29 | 37.10 | 0.88 | 0.44 | 0.91 | 0.87 | 0.16 | 1.54 | -0.03 | 0.04 | True | ROBUST |
| FailedBear-Turn | 415.00 | 64.34 | 31.81 | 0.88 | -0.62 | 0.84 | 0.80 | -1.35 | 2.95 | 0.04 | 0.04 | False | WEAK |
| HighBase-15mDip | 15776.00 | 94.00 | 48.61 | 1.12 | 0.60 | 0.85 | 0.77 | 0.01 | 1.69 | 0.27 | 0.08 | True | ROBUST |
| Atomic-R | 1534.00 | 59.91 | 52.67 | 0.79 | -0.38 | 0.80 | 0.75 | -1.29 | 2.28 | -0.01 | 0.05 | False | WEAK |
| NS→SC | 360.00 | 43.61 | 9.17 | 0.60 | -1.17 | 0.71 | 0.73 | -2.57 | 3.48 | -0.11 | -0.02 | False | WEAK |
| G3→L46 🕐 | 13854.00 | 68.80 | 30.84 | 0.71 | -0.00 | 0.67 | 0.63 | -0.40 | 1.80 | 0.05 | 0.04 | False | WEAK |
| D+L1 | 2931.00 | 66.39 | 30.02 | 0.73 | 0.00 | 0.68 | 0.61 | -0.65 | 1.85 | 0.05 | 0.07 | True | REGIME-CARRIED |
| 🔄DualReclaim | 1176.00 | 96.26 | 74.74 | 1.04 | -0.47 | 0.72 | 0.59 | -1.96 | 2.54 | 0.33 | 0.13 | False | WEAK |
| Atomic | 27338.00 | 67.06 | 31.04 | 0.60 | 0.14 | 0.55 | 0.52 | -0.23 | 1.27 | 0.05 | 0.03 | True | REGIME-CARRIED |
| ZRT | 7639.00 | 62.15 | 39.34 | 0.47 | 0.01 | 0.47 | 0.42 | -0.33 | 1.19 | 0.00 | 0.05 | True | REGIME-CARRIED |
| QZ-Capit | 30526.00 | 60.31 | 28.87 | 0.47 | 0.11 | 0.46 | 0.42 | -0.10 | 0.99 | 0.01 | 0.04 | True | REGIME-CARRIED |
| QZ-Capit-Rev | 19248.00 | 56.37 | 25.67 | 0.31 | -0.14 | 0.35 | 0.31 | -0.33 | 0.97 | -0.04 | 0.04 | False | WEAK |
| ZRT🟢 | 6803.00 | 61.91 | 39.78 | 0.34 | -0.13 | 0.34 | 0.29 | -0.43 | 1.11 | -0.00 | 0.06 | False | WEAK |
| 🎯Confluence | 5275.00 | 64.95 | 41.69 | 0.32 | -0.30 | 0.26 | 0.22 | -0.81 | 1.12 | 0.05 | 0.04 | False | WEAK |
| ppr×NS | 2801.00 | 63.23 | 18.49 | 0.23 | -0.41 | 0.23 | 0.19 | -1.01 | 1.67 | -0.00 | 0.04 | False | WEAK |
| Parabola | 51434.00 | 80.81 | 26.05 | 0.36 | 0.14 | 0.19 | 0.18 | -0.14 | 0.49 | 0.17 | 0.01 | True | REGIME-CARRIED |
| 🏆L34→L34 | 263.00 | 70.34 | 18.63 | 0.14 | -1.79 | 0.05 | 0.06 | -2.87 | 3.67 | 0.09 | -0.00 | False | WEAK |
| P55 | 13330.00 | 59.03 | 19.46 | -0.05 | -0.40 | -0.06 | 0.01 | -0.49 | 0.62 | 0.02 | -0.08 | False | WEAK |
| Zone-Retest | 64465.00 | 61.60 | 37.07 | -0.01 | -0.23 | -0.02 | -0.05 | -0.38 | 0.28 | 0.02 | 0.03 | False | WEAK |
| 🎬StopVol-Confirm | 2261.00 | 95.22 | 73.68 | 0.28 | -0.62 | -0.01 | -0.14 | -1.55 | 1.07 | 0.29 | 0.13 | False | WEAK |
| RTB-Base | 17841.00 | 54.69 | 25.82 | -0.34 | -0.73 | -0.31 | -0.34 | -0.92 | 0.36 | -0.03 | 0.03 | False | WEAK |
| Washout | 11302.00 | 55.97 | 38.75 | -0.38 | -1.06 | -0.37 | -0.40 | -1.41 | 0.71 | -0.00 | 0.03 | False | WEAK |
| L34camp→REV | 239.00 | 56.49 | 27.62 | -0.74 | -2.59 | -0.78 | -0.83 | -4.13 | 2.94 | 0.04 | 0.05 | False | WEAK |

## Identification layers (piv3 lift, VERIFY)
| layer | n | lift (location) | lift (location + candle) [CI] | label |
|---|---|---|---|---|
| TURN+ top decile | 143609 | 1.498 | 1.153 [1.114, 1.190] | SURVIVES |
| anatomy rev+RS | 92140 | 1.056 | 0.945 [0.887, 1.008] | CANDLE-CARRIED |
| U7-9 | 18789 | 0.947 | 0.927 [0.846, 1.015] | NULL |
| U1-3 | 57883 | 0.966 | 0.969 [0.890, 1.061] | NULL |
| DN7-9 | 14318 | 0.972 | 1.159 [1.064, 1.249] | SURVIVES |
| DN1-3 | 87505 | 1.008 | 1.153 [1.077, 1.242] | SURVIVES |
| BLUE | 11671 | 1.444 | 1.348 [1.300, 1.394] | SURVIVES |
| CYAN | 29965 | 1.320 | 1.229 [1.181, 1.285] | SURVIVES |
| FUCHSIA | 83259 | 1.190 | 1.153 [1.115, 1.192] | SURVIVES |

## How to read / what not to do
- Do not re-tier from this table: it is one simulator on one window. A family that is flat here but 5/6-year positive in the book needs a fresh sealed re-validation on its own terms (its own sim, its own gates) before any change — the deflation audit's rule.
- The regime is a stratum worth adding to every future xbook (it moves UP-only families by ~0.3 pp); the ⚖️ count changes little once the regime is in.
- The identification numbers the book quotes for 🔄 and ▽△ should be read as candle-inclusive; the colours and the DN codes stand.
