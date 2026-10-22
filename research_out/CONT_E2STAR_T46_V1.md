# CONT_E2STAR_T46_V1 — 🔺 + E2★ + T4 and 🔺 + E2★ + T6

Sealed 2026-10-22, seal `0d8341ec213628c2`, k = 2. Code, spec and `out.txt` are in `research_out/cont_e2star_t46_v1/`.

**This is a second look.** It splits the parent 🔺+E2★, which was NULL in CONT_E2STAR_V1. The T4/T6 choice came from a composition table, with no outcome seen. A pass would be a forward-test candidate only.

## Verdict ($21-89): 0 / 2

| cell | MINE adj | MINE CI | VERIFY adj | VERIFY CI | VERIFY years 24 / 25 / 26 | verdict |
|---|---:|---|---:|---|---|---|
| 🔺+E2★+T4 | **+3.45** (n 328) | [+1.05, +6.35] | +2.56 (n 507) | [−1.08, +7.06] | −2.60 / +4.75 / +3.43 | NULL |
| 🔺+E2★+T6 | +1.86 (n 145) | [−1.08, +4.60] | −0.19 (n 183) | [−4.20, +3.79] | −0.71 / −1.86 / +1.50 | NULL |

## T4 — the strongest candidate in today's series, but not proven

- **Two windows.** It is positive in both. The MINE CI excludes 0, while the VERIFY CI is wide because n is 507.
- **The 2024 year.** It is −2.60, so it fails the "2 of 3 VERIFY years" rule only through the CI.
- **Does E2★ add to T4?** This part is descriptive. Compared with 🔺+T4 without E2★:

| band | MINE | VERIFY |
|---|---:|---:|
| $21-89 | +3.06 | +1.97 |
| $8-21 | +1.46 | +5.46 |
| $89+ | +0.62 | −0.06 |

- **Other bands, VERIFY.** $8-21 is +5.63 and $89+ is +1.20. Both are positive, but neither CI excludes 0.
- **Caveats.**
  - 2025 carries VERIFY at +4.75. The known "T4 = 2025 artifact" from the T6-SC study points the same way.
  - A sub-cell of a NULL parent is the classic place for a chance winner.
  - n is small.

## T6 — nothing

T6 is NULL in $21-89. The other bands are thin or negative. E2★ subtracts from T6 in VERIFY in every band, by −0.6 to −2.8.

## Expectation check

- **Both NULL:** ✔
- **T4 positive in 2025 but not in MINE:** ✘. T4 was positive in MINE too (+3.45).
- **T6 THIN or NULL:** ✔

## Consequence

- **Builds.** Nothing is built.
- **Forward candidate.** 🔺+E2★+T4 is the one cell from today worth a forward test. In $21-89 it occurs about 15-20 times a month, so a clean forward read needs about 18-24 months of events.
