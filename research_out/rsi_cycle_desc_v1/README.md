# RSI_CYCLE_DESC_V1 — descriptive map of the user's RSI cycle (no mining, no edge claim)

Definitions in run.py docstring (oversold < 30, test level 50, fail < 30 in phase 1 / < 40 in phase 2). 1D canonical bars,
liquid, starts 2021-10-04..2026-07-20. Frequencies are stable MINE vs VERIFY unless noted. Returns are RAW (no control).

## Phase 1 — oversold → 50 → pullback → retest (30,700 episodes)
| step | result |
|---|---|
| oversold exit → RSI 50 before re-oversold | **52 %** (48 % re-oversold); median 9 bars, +5.6 % price |
| after the first 50 touch, back below 50 within 20 bars | **87 %**, median 2 bars |
| retest: reclaim 50 before RSI < 30 | **89 %**; median retest low RSI 44.5; 69 % stay ≥ 40; 75 % higher low |
| after reclaim: close above the pre-pullback high H1 within 20 bars | 63 % (fail RSI<40 29 %) |
| return reclaim → +20 bars | median **+0.2 %**, mean +0.5 % |
| by retest depth (min RSI) | ≥45: breakout 69 %, ret20 +0.04 · 40-45: 64 %, +0.36 · 30-40: 49 %, +0.95 |

## Phase 2 — RSI crosses 60 → test of 50 → hold → breakout (111,966 starts)
| step | ALL | MINE | VERIFY |
|---|---|---|---|
| tests below 50 within 40 bars | 92 % | 94 % | 91 % |
| hold (back ≥ 50 before < 40) | 65 % | 63 % | 67 % |
| after hold: close above prior high within 20 bars | 42 % | 38 % | 45 % |
| return hold → +20 bars, median | −0.1 % | **−1.5 %** | **+0.6 %** |

## Reading
The user's cycle is an accurate DESCRIPTION (the 50 touch is followed by a pullback 87 % of the time, the retest
holds ~89 % / 65 %), but each decision point is close to a coin flip for what follows (reach 50 52/48; phase-2 breakout
42 vs fail 43) and the confirmed steps earn ≈ 0 raw over 20 bars; phase 2's sign depends on the regime (2021-23 vs 2024-26).
A shallow retest breaks out more often but earns less (the high is near). → the decision points are well-defined
places to ASK whether a sequence adds information; they are not an edge by themselves.
