# EARN_E1_STATE_V1 — result (SPEC_INTERACTION b3abbf8 · one run 2026-10-29) — **0 / 16 SUPPORTED**

E1 events: MINE 2,999 · VERIFY 2,197 · HOLDOUT 1,929. State is scored on 7,124 of 7,125 (engine sha matches FREEZE).
Two-sided test, each side at α 0.05/32. Δ = mean A2(on) − mean A2(off), MINE+VERIFY.

## Contrasts that were testable
| contrast | on / off n | Δ | bound | MINE | years | HOLDOUT Δ |
|---|---|---|---|---|---|---|
| PRE D1 LL-likeness top vs bottom tercile | 1640 / 1762 | **−0.79** | +0.44 (crosses 0) | −1.09 | 9/11 | −1.43 |
| PRE D2 stress HIGH | 430 / 4765 | −0.16 | | −0.25 | 5/11 | −1.61 |
| PRE D3a OVERSOLD vs NEUTRAL | 133 / 2964 | −0.37 | | −1.07 | 5/11 | −8.1 |
| PRE D3b STRONG+OB vs NEUTRAL | 1587 / 2964 | +0.27 | | +1.02 | 6/11 | +0.81 |
| PRE D4 participation | 3005 / 2190 | +0.13 | | +0.13 | 6/11 | +1.11 |
| PRE D5 EXPANDED | 779 / 4416 | +0.22 | | +0.73 | 4/11 | +1.65 |
| PRE D6 reclaim | 788 / 4407 | +0.02 | | −0.29 | 6/11 | −0.64 |
| PRE D7 trend damage | 602 / 2928 | +0.12 | | −0.79 | 6/11 | −3.22 |
| REACTION D1 | 1713 / 1703 | −0.10 | | −0.89 | 6/11 | +4.11 |
| REACTION D2 stress HIGH | 1265 / 3930 | −0.45 | | −0.31 | 7/11 | −1.05 |
| REACTION D5 EXPANDED | 4824 / 371 | −1.52 | +0.66 | −1.25 | 8/11 | +1.52 |
| REACTION D6 reclaim | 1470 / 3725 | +0.59 | −1.02 | +0.13 | 7/11 | −0.19 |

## Untestable or degenerate
- REACTION D3a has an on-arm of 0, and REACTION D7 has an on-arm of 1.
- REACTION D3b (n off 356) and D4 (n off 50) are degenerate.
- The reason is that the E1 reaction bar is by definition a ≥ 3 ATR up-bar on earnings volume, so the REACTION regime, participation and volatility are almost constant.

## Reading
- The state does not condition E1. E1 stands as it is.
- The only consistent-looking line is PRE D1:
  - a high LL-likeness on the day before the report gives −0.79;
  - it has the same sign in MINE, 9/11 years, and HOLDOUT.
- It is still exploratory:
  - its bound crosses 0 at the family α;
  - its largest year takes 30 % of the summed yearly Δ.
- It could only become a claim through a forward seal on new events.
