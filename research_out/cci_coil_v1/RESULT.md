# CCI_COIL_V1 — RESULT (seal 4111eb59fa1bb4ad) · 0/2 NULL, both are a first-test STOP

Book21, 2004-01-02 to 2026-10-28. M is the Book60 excess over the same-day market.

| test | MINE | VERIFY | HOLDOUT | pooled 2004-21 | bound | years | verdict |
|---|---|---|---|---|---|---|---|
| H1 CCI coil-retest signal | +0.07 | +0.19 | −0.11 | +0.14 (median −1.44) | block −0.05 | 12/18 | NULL (MINE < +0.10) |
| H2 RSI〰 ∧ CCI − RSI〰 ∧ ¬CCI | −0.01 | −0.02 | −0.40 | −0.02 | block −0.23 | 9/18 | NULL (MINE < +0.10) |

**Overlap.** 13 % of RSI signals have a CCI signal on t−3..t, so the redundancy stop did not fire. The CCI coil (−135..+170 for 20 bars) is much stricter than the RSI coil.

**H1 (CCI signal).**
- It is the same small tilt as the RSI coil signal: +0.14 vs +0.14.
- verdict_v3 WEAK, carried by the 2013-17 era only.
- Price bands: <$21 +0.70 · 21-89 +0.03 · ≥89 −0.54.
- Plateau stays at +0.09..+0.16; n30 is +0.30.

**H2 (CCI as confirmation of 〰).**
- The confirmation window does not matter: conf01 −0.01, conf03 −0.02, conf05 +0.02. HOLDOUT is −0.29..−0.40 in all three.
- The CCI coil plain kind (reclaim without push-and-retest) is −0.57.

**Post-hoc (cannot change a verdict).**
- Among RSI signals with a 1H washout but no 4H washout, CCI is +0.61 / +0.80 vs no CCI +0.23 / +0.19 in MINE / VERIFY.
- HOLDOUT reverses this: +0.07 vs +1.22. It was not pre-registered and the holdout contradicts it.
- The both-washed cell is not lifted by CCI: +0.29 / +0.61 / +0.28 vs +0.42 / +0.39 / +0.39.

**User examples.**
- COKE 2025-09-30: no CCI confirmation (CCI was −20 on the RSI reclaim day).
- AMD 2026-04-01: no CCI confirmation (CCI +128; it reclaimed 0 earlier and left the coil).

**Action.** Nothing changes.
