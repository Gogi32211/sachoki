# ANAT_RS_QUAD_V1 — ▽△ 💪 (RS vs SPY) × 🏆RS (RS vs sector) on bottoms

Sealed 2026-10-22, seal `85dff92f3f560b43`, k = 2. This is a second look at ▽△ 🔻 data, but the four-quadrant split was never read before. Code, spec and `out.txt` are in `research_out/anat_rs_quad_v1/`.

| quadrant | sector 🏆 | SPY 💪 | meaning |
|---|---|---|---|
| LEADER | ✓ | ✗ | strong inside a beaten sector |
| LAGGARD | ✗ | ✓ | a hot sector carries a weak name |
| BOTH | ✓ | ✓ | strong vs both |
| NONE | ✗ | ✗ | weak vs both |

## Test A — ▽△ 🔻 bottom bars: PASS (as registered)

Adjusted book-exit return, pp, by quadrant:

| | LEADER | BOTH | NONE | LAGGARD | LEADER − LAGGARD |
|---|---:|---:|---:|---:|---|
| MINE (2022-23) | +0.32 | +0.39 | **+0.59** | −0.07 | +0.39 [−0.37, +1.13] |
| VERIFY | **+1.76** | +1.17 | −0.41 | **−1.05** | **+2.80 [+2.08, +3.53]**; 24 +0.80 · 25 +4.36 · 26 +3.33 |

- **Consistent in VERIFY.** The result holds in both price bands ($21-89 +2.85, $89+ +2.65) and on both exchange groups (NASDAQ +3.18, other +2.63).
- **The weak side is MINE.** The contrast there is only +0.39, the CI includes 0, and it is negative for $89+ (−0.57) and NASDAQ (−0.52). The registered rule only asked MINE for the right sign, so it passes, but the effect is concentrated in 2024-26. The 2021 year is missing because ETF data starts in 2021-07 and RS needs a 120-bar warm-up.
- **In VERIFY, LAGGARD is the WORST cell.** At −1.05 it is worse than NONE (−0.41). A ▽△ 🔻💪 whose 💪 comes only from SPY, with the sector RS broken, is a false 💪.
- **LEADER beats BOTH:** +1.76 against +1.17. This is the same "leader in a laggard group" result the book found on edges (🥇).
- **The quadrants rank differently in MINE,** where NONE is the best cell. The ordering is regime-dependent, so the quadrants do not work as a law in every regime.

## Test B — the 🔻→🔺 trap: NULL (thin)

LEADER − LAGGARD is MINE +1.77 [−0.34, +3.66] and VERIFY +1.20 [−1.48, +3.52]. The direction matches test A in both windows, but the off-diagonal trap events are only 400-900 per window, too few for a verdict.

## Expectation check

- **A: PASS-leaning, about +1 to +2 pp.** ✔ It passed, but the VERIFY size of +2.8 is larger and MINE is weaker than expected.
- **B: same direction, thin.** ✔

## Consequence

- **Display proposal.** Show 🏆 next to 💪 on the ▽△ chip so all four quadrants are visible. The display is additive, and the user decides. 💪 without 🏆 would read as a warning, not a strength.
- **Caveat.** This is a 2024-26-heavy finding; in 2022-23 the split did not hold. Use it as context, not as a rule.
