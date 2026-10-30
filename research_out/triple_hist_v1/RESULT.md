# TRIPLE_HIST_V1 — RESULT · 0/3 (deciding first test STOP)

Sealed 273da3a. One run of run.py; the first launch crashed on NULL booleans before any outcome and was fixed with coalesce.
- 10.6 M eligible joined bars, 2004-21. 4H information is mature on 99.5 % of them.
- REV fires 178 k times; TRIPLE fires 21,125 times.

**First test (MINE): STOP.** TRIPLE +0.33 (< 0.5) and TRIPLE − REV +0.30 (< 0.5).

| test | n | mean | MINE / VERIFY | bound | years | verdict |
|---|---|---|---|---|---|---|
| H1 TRIPLE A2 | 21,125 | +0.17 | +0.33 / +0.04 | −0.16 | 11/18 | NULL |
| H2 TRIPLE − REV-without-(L34 & 4H) | 21,125 vs 157,272 | +0.24 | +0.30 / +0.19 | −0.05 | **14/18** | NULL |
| H3 REV base A2 | 178,397 | −0.04 | +0.06 / −0.14 | −0.26 | 9/18 | NULL |

**Ladder** (A2, MINE / VERIFY):

| | MINE | VERIFY |
|---|---|---|
| REV without L34 or 4H | −0.19 | −0.22 |
| REV | +0.06 | −0.14 |
| REV + 4H | +0.12 | −0.09 |
| REV + red L34 | +0.29 | −0.09 |
| **TRIPLE** | **+0.33** | **+0.04** |

- The ordering of the 2021-26 claim survives: each leg adds a little, and in 14/18 years the triple beats plain REV.
- But the size is about +0.2-0.3 pp, not +1.9. The REV base itself is ≈ 0, not +1.1.

**Descriptive.**
- The green-L34 "trap": REV + green L34 + 4H is +0.55 / +0.70 (n ≈ 250 per window). Not a trap on 20 years; the sample is tiny.
- REV + red L34 + MTF echo: +0.26 / −0.01.

**Reading.**
- The 💠 TRIPLE is a weak tilt (+0.2 pp over its own base, 14/18 years) on a base that is worth ≈ 0. The 2021-26 magnitudes (+1.1 base, +1.9 triple) were that era.
- It is not a signal, and the chip's tooltip figures (+2.05 % / PF 1.29) overstate it.
- Flag for the user (nothing changed): update the tooltip.
