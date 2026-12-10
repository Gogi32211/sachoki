# FAKE_BREAK_LTF_V2 — RESULT: 0/2 NULL. The 15m picture separates fake from real; it does not pay in the exit direction

Seal `78a75bdedfc53836` (spec 40780dce). Run 2026-12-11. 52,043 box exits (2004-26).

## Verdict
- **The classification replicates.** Both first tests passed on the untouched VERIFY 2013-21.
- **The money side fails.** Neither H1 nor H2 turns into a 20-session edge in the exit direction.
- **No Brain change.**

| | MINE 04-12 (screen) | **VERIFY 13-21 (decides)** | PROD 22-26 |
|---|---|---|---|
| H1 fake % Q1 → Q5 (early decisive → late push) | 29.6 → 37.4 | **29.7 → 34.5 (+4.8 pp ✓)** | 30.4 → 33.6 |
| H1 money Δ (Q1 − Q5, exit-direction excess, 20 s) | +0.51 | **+0.05** (bound −0.33, 6/9) → NULL | −0.15 |
| H2 fake % bottom → top tercile of the next first hour | 45.8 → 22.1 | **44.6 → 20.6 (−24 pp ✓; without k = 1 −17)** | 45.8 → 20.9 |
| H2 money: CONFIRMED vs all, entry 10:30 t+1 | −0.25 | **−0.21** (3/9) → NULL | −0.51 |

## Reading
- **"Fake or real" is predictable.**
  - The next session's first hour is the strongest separator: 21 % vs 45 % fake, the same in all three windows.
  - The exit-day 15m anatomy adds 3-8 pp.
- **"Real" does not mean "profitable from here".** After a strong morning follow-through the 20-session excess is negative.
  - Exit direction, 10:30 entry, top vs bottom tercile: MINE −0.25 / +0.24, VERIFY −0.21 / +0.25, PROD −0.51 / +0.34.
  - **Post-hoc:** buying the breakout after a weak first hour beat buying it after a strong one, in all three windows.
  - This is the opposite of the claimed side. It matches the known law: a pullback entry wins, a strength chase loses.
  - It can only become a new forward test, because every period has now been seen.
- **The same as FAKE_BREAK_V1 Law 2.** A fake label at 5 sessions does not carry a large move to the other side.
