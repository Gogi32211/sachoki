# TURN_SIG_MINE_V1 — which app signals does a 🔄+ spike strengthen? · 2026-10-12 · spec `e6f446394529da45`

**Search (MINE 2021-08..2023-12 only).**
- Cells: 1,542 = 257 signals (sig_*, extras, T/Z/L/VOL/U/DN one-hots, 73 edge families) × side (LOW / HIGH spike) × window (same bar / signal then spike / spike then signal).
- Each cell: xbook(signal with the spike) − xbook(the same signal without it).
- 434 cells eligible: positive in 2022, 2023 and $21-89.
- Top-20 by day-clustered t frozen: `TURN_SIG_MINE_V1_selected.json`, sha `2311c17d72d9a1cb`. The null max t for 1,542 cells is ≈ 3.8; the top t was 9.5.

**What the top-20 really was.** All 20 are LOW side and generic (T/Z any, not-extended, VOL=L, FLY, L2/L4, BF-buy, VBO↑ …), each about +0.6..+1.0 pp. That is one common factor — "a recent low-side 🔄+ spike" — not 20 discoveries.

**VERIFY 2024-01..2026-07-16 (read once): 0 / 20 PASS, and the sign FLIPPED.** Every cell is negative, about −0.3 pp:

| example | MINE diff | VERIFY diff | CI (99.75 %) | 2024 / 25 / 26 |
|---|---:|---:|---|---|
| sig_not_ext, spike then signal | +0.64 | −0.36 | −0.67..−0.05 | −0.3 / −0.6 / −0.1 |
| sig_tz, spike then signal | +0.64 | −0.36 | −0.64..−0.09 | −0.3 / −0.6 / −0.1 |
| vbo_up, signal then spike | +1.04 | −0.14 | −0.77..0.55 | −0.4 / −0.1 / +0.2 |
| sig_conso, spike then signal | +0.42 | −0.03 | −0.25..0.23 | −0.1 / −0.0 / −0.0 |

**Verdict.**
- The "recent low spike helps" factor was a 2022-23 regime effect: bear market, then a choppy recovery. In 2024-26 it reversed.
- No app signal is reliably strengthened by a 🔄+ spike.
- The two significant negatives (not_ext, tz) are a reversal of a mined positive, not a pre-registered veto, so they are not used.
- **Line closed. Nothing built.**
