# ZONE1011_BREAK_V1 — RESULT · 0/4 (deciding first test STOP)

Sealed d4145f1; one run (run.py).
- 1.48 M Q bars on the frame (shape-ok 96 %).
- 182,119 zone events (onsets of ≥ 3 Q in 14). Median span 11 bars; H_atr quintile cuts 2.0 / 2.6 / 3.1 / 3.9.
- Control: 1.34 M random range bars with n4 ≤ 1 and matched span lengths.
- Breakout within 20 bars:

  | | UP | DOWN | none |
  |---|---|---|---|
  | events | 47.1 % | 41.2 % | 11.7 % |
  | control | 44.4 % | 42.0 % | 13.7 % |

**First test (MINE): STOP.** x_FT is UP +1.57 pp and DOWN +1.78 pp, both < 3; A2 is UP −0.16 and DOWN +0.03.

| test | n (M∪V) | mean | MINE / VERIFY / HOLDOUT | bound | years | verdict |
|---|---|---|---|---|---|---|
| H1 FT UP vs control (pp) | 40,701 | +1.73 (43.3 vs 41.6 %) | +1.57 / +1.88 / +2.10 | −0.14 | 13/18 | NULL |
| H2 FT DOWN vs control (pp) | 30,294 | +0.89 (40.3 vs 39.4 %) | +1.78 / +0.09 / −1.02 | −2.41 | 10/18 | NULL |
| H3 A2 UP (> 0) | — | −0.11 | −0.16 / −0.07 / +0.19 | −0.32 | — | NULL |
| H4 A2 DOWN (< 0) | — | +0.01 | +0.03 / −0.02 / +0.21 | +0.26 | — | NULL |

- Control A2 is UP −0.18 and DOWN +0.22.

**Descriptive.**
- **Outcomes of the breakout:**

  | | measured move | failed (other side first) | time-out |
  |---|---|---|---|
  | UP, events | 43 % | 22 % | 34-35 % |
  | UP, control | 39-40 % | 22 % | 38-39 % |
  | DOWN, events | 40 % | 25-27 % | 33-35 % |
  | DOWN, control | 36-38 % | 24 % | 38-39 % |

  - The 10/11 zones resolve slightly more decisively (fewer time-outs), but the opposite side is hit just as often. Direction is no better predicted, and there is no payoff.
- False breakouts (a close back inside within 5 bars): 55-59 % for events and control alike. More than half of all breakouts fall back.
- **Spring** (DOWN break reclaimed within 5 bars, ~58 % of DOWN breaks): A2 at reclaim is +0.21 / −0.21 / +0.10 vs control +0.22 / −0.04 / −0.05 (MINE / VERIFY / HOLDOUT). Nothing.
- **Volume at the breakout bar** is the strongest descriptor, but it is generic (post-hoc DESC_VOL.json, MINE ∪ VERIFY):

  | breakout-bar volume ratio | UP FT events | UP FT control | DOWN FT events | DOWN FT control |
  |---|---|---|---|---|
  | < 1 | 39 % | 35 % | 36 % | 33 % |
  | 1-2 | 44 % | 40 % | 41 % | 37 % |
  | ≥ 2 | 56 % | 53 % | 52 % | 48 % |

  - Within each volume band, events are about 3-4 pp above the control. Post-hoc, and not H_atr-matched.
  - A2 stays ≈ 0 in every band.
- RSI at the zone end: UP from RSI ≥ 70 A2 +0.35 (n 3,770); DOWN from RSI < 30 x_FT −2.7. Small and post-hoc.

**Reading.**
- The user's picture is half right. 10/11 clusters do mark a compressed, two-sided zone, and its breakouts are a little more decisive (+1.7 pp measured-move rate, fewer time-outs, the same sign in all three eras).
- But the effect is below the 3 pp bar, it is not directional (failures are equally frequent), and it is worth nothing in Book terms (A2 ≈ 0 both ways, same as an ordinary range).
- Volume on the breakout bar matters far more than whether the zone was made of 10/11 bars, and even that does not pay under the Book exit.
