# HEAVY_CLOSE_V1 — a "heavy close" colour (absorption into the close)? · 2026-10-12 · spec `2736e1b3c7ee1cf5`

**Idea (user).** AMD's validated floor entries (Feb-Mar 2026) all had a heavy close (C 0.9-1.55× norm), while the colours require a light close. Would a heavy-close colour mark absorption at floors and add a signal?

**Definition (fixed).** 🟫 = C ≥ 1.3 × own norm AND C ≥ M. It covers **21.2 %** of days (p90 ticker 26 %, no flooding). Overlap with support-family fires: 9.8 % of 🟫 days are a fire; 19.3 % of those fires are 🟫 (per family 13-23 %) — i.e. the same share as any day: the colour is not where the support edges fire.

**VERIFY 2024-01..2026-09 read once, k=7 (99.29 % CI).**

| test | nA | VERIFY | CI | 2024 / 25 / 26 | $21-89 | verdict |
|---|---:|---:|---|---|---:|---|
| turn at new 10-day LOW (expected > 1) | 45,510 | ×0.924 | 0.855..1.005 | 0.94 / 0.89 / 0.94 | 0.92 | **FAIL — fewer bottoms, not more** |
| turn at new HIGH (expected < 1) | 50,845 | ×0.920 | 0.867..0.979 | 0.94 / 0.88 / 0.94 | 0.91 | PASS (continuation) |
| turn elsewhere | 214,444 | ×0.922 | 0.860..0.987 | 0.92 / 0.92 / 0.92 | 0.92 | PASS (continuation) |
| return LOW | 39,406 | +0.30 pp | −0.10..0.74 | 0.0 / +0.2 / +0.9 | +0.30 | NULL |
| return HIGH | 46,941 | −0.03 | −0.37..0.30 | +0.2 / +0.3 / −0.8 | +0.04 | NULL |
| return elsewhere | 192,077 | +0.28 | 0.07..0.49 | +0.2 / +0.5 / +0.1 | +0.30 | PASS (tiny) |
| booster on support fires | 30,717 | +0.46 | −0.04..1.02 | −0.1 / +0.4 / +1.4 | +0.08 | NULL |

**Reading.**
- A heavy close means *continuation*, everywhere — including at a new low, where it brings ~8 % fewer bottoms, the opposite of the absorption hypothesis. On AMD the heavy-close floor days became bottoms because the floor held (Zone-Retest), not because of the close.
- It does not strengthen the support edges (+0.46 pp, CI crosses 0, 2024 negative).
- The two "passes" (fewer turns at highs / elsewhere) are the ordinary-day effect already known from the Δ scan (Δ ≤ −2, 69 % of days, ×0.955), and +0.28 pp elsewhere is too small to act on.
- **Nothing built.** 🟫 would colour one day in five and say "nothing special".
