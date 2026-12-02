# QUIET_BOTTOM_V1 — 0/2, both STOP on the first test, and on the WRONG side (seal 823d231863a5cf85)

Universe: eligible lake rows with close ≥ $3. M20 = 20-day excess over the same-day market. Δ = vs the deep-fall control, matched by year × ATR quintile × price band.

| H | arm | MINE M20 / Δ | VERIFY M20 / Δ | HOLDOUT M20 / Δ | pooled M20 (median) | years > 0 | verdict |
|---|---|---|---|---|---|---|---|
| H1 | 4th quiet tight day at a deep-fall bottom | −0.74 / −0.91 (n 5,246) | −0.69 / −0.30 (6,119) | −2.86 / −1.65 (5,465) | −0.71 (−1.00), block −1.42 | 6/18 | STOP |
| H2 | first volume thrust out of such a base | −1.13 / −0.67 (1,367) | −2.00 / −0.63 (1,577) | −2.12 / +0.04 (1,321) | −1.60 (−1.76), block −2.34 | 3/18 | STOP |

## Notes

**A quiet bottom is a bad sign, not a base.**
- The deep-fall days themselves rebound: control C1 has M20 +0.76 in MINE and +0.25 in VERIFY (HOLDOUT −0.54). This is "buy weakness".
- Quiet days at the bottom do not rebound; they keep bleeding.
- The dose is monotone: the more quiet days in a row, the worse. Streak 1 → 4, M20:
  - MINE −0.13 → −0.74;
  - HOLDOUT −1.30 → −2.86 (streak 5: −4.14).
- It is negative in 4 of 5 eras. Only 2013-17 shows Δ +0.19.

**The thrust out of a quiet base is worse still.**
- Volume thrusts in a deep fall are bad in general: control C2 M20 −0.28 / −1.85 / −2.45.
- After a quiet base they are worse again in MINE and VERIFY.

**By price band.**
- ≥ $89 quiet bottoms are the worst: −3.71 (median −4.69).
- < $21: mean +0.23 but median −0.41.

**Other checks.**
- Coil-Floor overlap 0.3 % — a different animal.
- USAR 2026-11 by the rule: 3 quiet days with the half-day skipped, so no H1. It rose anyway; that is one case.

**Post-hoc.** The negative side was seen on all three windows, so a veto ("a quiet bottom after a deep fall → don't buy the bounce") can only be tested on data after now (a forward seal), not re-tested on 2004-26.
