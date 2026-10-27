# LL_HL_WAVE2_V1 — early wave-2 entry after an LL, stop under the LL: 0/5 (2026-10-27)

**Question (user, Elliott 1-2 idea).** After a confirmed 3-3 LL (wave-1 start) and a confirmed first pivot high (wave-1 top), buy early
inside the pullback (wave 2): the first bar that makes a new pullback low still above the LL. The stop sits under the LL. Atlas quality
(HL bar, LL bar, top bar) and the top type (HH vs LH) are the sorters. Seal `f727978f5b146c6e`, k = 5, Protocol v2.
Control: every Book2-eligible bar in the same cell (date × band × ATR quintile), traded with the identical rule and the **identical stop distance**.

## Verdicts (A_s = event − same-stop control, pp)
| test | VERIFY | MINE | years + | verdict |
|---|---|---|---|---|
| H1 first candidate of every setup (n V 107,696) | **−0.02** [95 % block −0.11] | +0.16 | 11/17 | FAIL |
| H2 atlas-good HL bar − atlas-bad | **−0.29** | +0.04 | 8/17 | FAIL (wrong sign) |
| H3 atlas-good LL − bad | +0.09 | +0.00 | 9/17 | FAIL |
| H4 after HH − after LH | +0.05 | −0.18 | 6/17 | FAIL |
| H5 atlas-strong top − weak | +0.28 [95 % +0.03, family −0.08] | **−0.22** | 10/17 | WEAK by rule, MINE opposite sign → noise |

## Descriptive (VERIFY, first candidate)
- Raw mean +0.62 %, median −2.8 %, win 29 %; same-stop control +0.63 % → the setup behaves like a random bar with the same stop.
- **Stop under the LL is hit in 66 % of trades** (86 % when the stop is < 3 % away, 48 % at 8-15 %).
- Yet **79 % of setups trade above the wave-1 top within 60 bars**: the LL is usually swept first, then the move comes. The stop is
  taken out by the undercut, not by a failed structure — the book's spring / undercut law again (HL_RS_V1: undercut +1.92 > HL +1.03).
- HH vs LH: structurally different (HL holds 75 % vs 48 %, census 7626a00) but the payoff is the same: HH trades carry a wider stop
  (7 % vs 4 %), fewer stop-outs (59 % vs 73 %), and the same excess.

## Reading
Identifying the wave-2 low (atlas top tercile 34 % vs 25 %) does not pay; the protective stop under the LL is where the trade dies.
Nothing built; results go to the user. Artifacts: `ll_hl_wave2_v1/{spec.json, run.py, run.out, RESULT.json, events.parquet}`.
