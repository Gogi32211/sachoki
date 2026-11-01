# STRENGTH_BOOK_V1 — RESULT (run 2026-11-01, spec cf4d550)

**0/3 SUPPORTED — all three WEAK.** Outcome = A2 − same-day same-RSI-bucket mean (pp).

T0 (MINE, add over same-day RS+ bars): E1 **+1.02** (n 48,291) · crest sync CR **+0.07** (n 191,845) → not STOP (E1 passes), CR alone would have stopped.
Overlap: 79 % of E1-window bars and 81 % of CR bars are RS+ bars.

| test | MV | MINE | VERIFY | HOLDOUT | block bound | years | share | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 RS&E1&CR − best single (E1 only) | +1.39 | +0.41 | +2.55 | +0.59 | +0.34 | 7/11 | 0.24 | WEAK (years) |
| H2 ladder L3 − L1 | +1.25 | +1.18 | +1.39 | **−1.32** | +0.39 | 9/11 | 0.23 | WEAK (not monotone in VERIFY) |
| H3 E1&RS − E1&¬RS | +0.90 | +0.17 | +1.66 | +1.48 | +0.15 | 7/11 | 0.35 | WEAK (MINE small, 2019-21 made) |

Ladder (mean EX by number of active flags):

| rung | MINE | VERIFY | HOLDOUT | events/day |
|---|---|---|---|---|
| 0 | −0.28 | −0.36 | −0.39 | ~1,400 |
| 1 | +0.26 | +0.47 | +0.59 | ~1,000 |
| 2 | +0.51 | +0.32 | +0.37 | ~140 |
| 3 | +1.44 | +1.86 | −0.74 | ~4 |

Cells (EX MINE / VERIFY / HOLDOUT):
- RS only +0.25 / +0.49 / +0.64 — the stable one, rising.
- E1 only (no RS, no CR) +1.04 / −0.68 / −1.33 — E1 without RS decays to negative.
- E1 & RS (no CR) +1.21 / +0.82 / +0.28 — E1's add over RS shrinks from ~+1 to ≈ −0.4 by 2024-26.
- RS & CR (no E1) +0.35 / +0.21 / +0.40 — crest sync ≈ RS (adds ≈ 0).
- all three +1.44 / +1.86 / −0.74 (n 6,605 / 4,087 / 3,515).

**Reading.** RS is the only flag that holds in every window. E1 is real early (2013-18) and inside RS it still helped through 2023,
but its increment is gone in 2024-26. Crest sync adds nothing beyond RS (it mostly *is* RS). The top rung is thin (~4/day)
and flipped negative in HOLDOUT. No combination clears the bar; nothing goes to Brain/UI.
