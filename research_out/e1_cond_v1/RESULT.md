# E1_COND_V1 — 0/3: H1 STOP · H2 NULL · H3 NULL

**Seal:** 3f8e1f4f0ec05d02

**Design.** Each test compares its arm with the rest of E1 in the same window. Values are market-excess M.

| test | MINE 2004-12 | VERIFY 2013-21 | pooled | block bound | years | HOLDOUT 2022-26 | verdict |
|---|---|---|---|---|---|---|---|
| H1 60-d pre-report return ≤ 0 | −0.25 | −1.23 | −0.91 | −1.78 | 7/18 | +0.98 | STOP — backwards |
| H2 reaction volume ≥ 3× | +0.66 | +0.69 | +0.63 | −0.47 (day bound −0.34) | 11/18 | +0.81 | NULL |
| H3 SPY > EMA200 | +1.46 | −0.93 | +0.55 | −2.95 | 10/15 | −1.31 | NULL |

## Groups

| test | arm M (MINE / VERIFY / HOLDOUT) | rest M (MINE / VERIFY / HOLDOUT) | share of E1 in the arm |
|---|---|---|---|
| H1 pre-report ≤ 0 | 0.71 / 0.58 / 1.44 | 0.96 / 1.82 / 0.46 | 38 % |
| H2 high volume | 1.01 / 1.52 / 1.10 | 0.36 / 0.83 / 0.29 | 78 % |
| H3 up-regime | 1.19 / 1.32 / 0.69 | −0.27 / 2.25 / 2.00 | 89 % |

## Read

- **H1 is backwards.** E1 after a run-up does better than E1 after a flat or falling stretch in 2004-21, so momentum confirmation helps. The pessimism-reversal idea is rejected; 2022-26 flips.
- **H2 points the same way in all three windows** (+0.66 / +0.69 / +0.81). The low-volume group is small (22 %) and the tail is wide, so the bounds stay below 0. It is a direction, not a result.
- **H3** helps in 2004-12 only. Down-regime E1 did better in 2013-26.

## Seen splits (descriptive only)

- Timing: AMC +1.93, BMO +2.26, no cue +1.09.
- Price band: $8-21 +2.09, $21-89 +0.83, ≥ $89 +1.48.

E1 stays as it is.
