# SEQ_LONG_V1 (seal f50adbcacb285aa5) — 3-5 bar TZ+L patterns: no usable pattern; the longer the pattern, the less it carries

Families: A3/A4/A5 = direction+L (T|L46, Z|L25 …) in exact order over 3/4/5 bars; C2/C3 = exact TZ+L tokens with gaps
in a 5-bar window (X … Y at t; X … Y … Z at t). Exact TZ+L at 4-5 bars has 0 sequences with n ≥ 300, hence A and C.
Mined on MINE (2021-10..2023), read once on VERIFY (2024-01..2026-07). Outcome Book.adj (+ ATR barrier).
Implementation note: pattern end bars and the repeat-drop scan use liquid bars (Book.liq); lag bars may be any bar of the ticker.

## Part 1 — standalone (6,278 eligible keys: C2 2,688 · C3 2,029 · A4 744 · A3 591 · A5 226)
| set (63) | MINE | VERIFY | placebo p5 / p50 / p95 | deciding |
|---|---|---|---|---|
| top 1 % | +1.74 | **+0.26** | −0.09 / +0.07 / +0.25 | CONTINUE (by 0.006) |
| bottom 1 % | −2.06 | **+0.14** | | MINING_NULL |

- **0 / 63 CANDIDATE.** 39/63 positive on VERIFY, median +0.37; only 3 beat their own last 2 bars (lower bound > 0),
  and those 3 fail on the multiplicity bound / years / barrier.
- Rank IC MINE vs VERIFY: −0.005 overall; A4 −0.054, A5 −0.046 (the 4-5 bar patterns order NOTHING out of sample).
- Share of the top set: C2 29, C3 18, A3 8, A4 8, A5 0.

## Part 2 — inside Edge fires, within setup (5,113 cells)
| set (51) | MINE | VERIFY | placebo p5 / p50 / p95 | deciding |
|---|---|---|---|---|
| top 1 % (booster) | +2.95 | **−0.08** | −0.33 / −0.03 / +0.30 | MINING_NULL |
| bottom 1 % (damper) | −3.16 | **−0.13** | | MINING_NULL |

Rank IC −0.004.

## Conclusion
Joining TZ with L and lengthening to 3-5 bars does not add what 2-bar sequences lacked: standalone the top set is
borderline as a group with no usable member; inside Edge it is null. Together with SEQ_TARGET_MINE_V1 and EDGE_SEQ_COND_V1
the bar-code sequence line is closed at 2, 3, 4 and 5 bars, exact or coarse, with or without gaps. Option B
(user-defined semantic TZ groups) remains untested.
