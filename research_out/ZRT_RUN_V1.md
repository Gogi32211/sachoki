# ZRT_RUN_V1 — three consecutive Zone-Retest fires are not a stronger (or weaker) retest (2026-10-18)

**Question (user: "sami bari miyolebit ZRT edge roca gvaqvs, amis mere tu aris shemobruneba").** Spec sealed `d11125962fb0cac8`, k = 4, VERIFY 2024-01-01..2026-07-20 read once. ZRT reproduced verbatim from edge_replay (25-bar causal low ×[0.90, 1.03] touch, close ≥ ref, green bar, ≥1 prior touch in 15 bars) on the same 3M dollar-volume floor; 291,852 fires: single 72 %, run2 21 %, run3 5.2 %, run4+ 1.7 %.

**Labels.** Return = book exit; TURN = close ≥ close + 2·ATR within 20 bars before low − 1·ATR breaks, contrasted inside candle-quartile strata. Control = single ZRT (fires at t, not t−1), matched by date × band × ATR% quintile.

## Results (VERIFY; Δ = run − single, CI at α 0.05/4)
| band | cell | N | raw mean / med / win | Δ return [CI] | years 24/25/26 | P(turn) run vs single, candle-matched Δ |
|---|---|---|---|---|---|---|
| $21-89 | single | 43,077 | +1.97 / +0.23 / 50.6 % | — | | 0.396 |
| | run2 | 13,463 | +1.85 / +0.67 / 51.8 % | +0.37 [−0.19, +0.91] | +0.17 / +0.15 / +1.13 | +0.003 [−0.015, +0.021] |
| | **run3** | 3,716 | +1.54 / +1.15 / 53.6 % | **−0.05 [−0.85, +0.81]** | −0.21 / +0.44 / −0.66 | **−0.002 [−0.030, +0.021]** |
| | run4+ | 1,449 | +2.03 / +1.99 / 58.0 % | −0.45 [−1.74, +0.80] | −0.33 / −0.20 / −1.19 | +0.011 |
| $8-21 | single | 19,851 | +1.40 / −5.10 / 42.0 % | — | | 0.372 |
| | **run3** | 1,237 | −0.08 / −3.03 / 42.4 % | **−0.29 [−1.73, +1.22]** | −0.07 / +0.33 / −1.64 | −0.014 [−0.059, +0.031] |
| | run4+ | 362 | +2.66 / −0.41 / 48.9 % | +1.98 [−0.87, +5.06] | +1.45 / +3.18 / +1.27 | +0.040 |

MINE agrees (run3 Δ +0.19 / −1.11, turn Δ −0.007 / +0.023). Descriptive axes (run3+, VERIFY $21-89): volume **drying** over the run +1.36 / med +1.12 vs **rising** +1.93 / +1.73 (MINE −0.76 vs +0.86) — drying is worse, not better; ⚖️ ≥ 4 single +2.10 vs run3+ +1.51, ⚖️ ≤ 3 +1.63 vs +1.82 — the run adds nothing to the evidence count.

## Reading
1. **The run length carries no information** — return Δ within ±0.5 pp with CIs through zero, P(turn) identical to three decimals once the candle is held fixed (≈ 0.38–0.40 for every cell: a ZRT bar is followed by +2 ATR before −1 ATR about 2 times in 5, whether it is the first, second or third fire).
2. **Raw medians rise with the run (+0.23 → +0.67 → +1.15 → +1.99)** but the matched Δ does not: runs cluster in low-ATR names and in calm weeks, and matching removes it. The dispersion is smaller, the edge is not larger.
3. **"Supply drying up over the retest" does not pay.** The Wyckoff reading of AMD's 03-02…03-05 (three ZRT bars on falling volume) is a description of that episode, not a rule; the population says the opposite direction, weakly.
4. The single-ZRT population is the bull-window control in disguise (+1.97 / med +0.23 / 50.6 %, same as FLAT6's Zone-Retest row): the edge is ~+0.7 pp ATR-matched, and no sub-pattern of consecutive fires improves it.

## Verdict
NULL (0/4). A third consecutive ZRT is the same signal as the first; neither a stronger buy nor a weakening floor. Nothing built, nothing displayed. Artifacts: `zrt_run_v1/{spec.json, run.py, out.txt, fires.parquet}`.
