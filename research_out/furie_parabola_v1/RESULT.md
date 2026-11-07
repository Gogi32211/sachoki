# FURIE_PARABOLA_V1 — 0/2 STOP (seal f1b41ef3d2cf6b72)

**Verdict: neither hypothesis survives the first test.**
- **H1 (both curves bend up):** slightly *negative*.
- **H2 (the bend over plain ↑↑):** MINE is below the bar and VERIFY flips sign.

The first test's overlap check passed: PARA2 covers 35 % of UU in MINE, so the bend is a distinct state.

| arm | MINE | VERIFY | HOLDOUT | MINE+VERIFY | years + | block bound | verdict |
|---|---|---|---|---|---|---|---|
| H1 PARA2, A2 | −0.05 | −0.10 | −0.04 | −0.08 | 4/18 | −0.13 | STOP (NULL) |
| H1 trend-adjusted (TA) | −0.07 | −0.13 | −0.03 | −0.10 | — | — | — |
| H2 bend over UU (CA) | +0.19 | −0.06 | +0.05 | +0.06 | 11/18 | −0.07 | STOP (NULL) |

Events: 354,546 in MINE+VERIFY, after the 20-bar cooldown. They fall on 4,387 days across 8,801 tickers. The median A2 is about −1.8 in every window.

**By year (H1, day-mean A2).**
- Positive in only 5 of 23 years: 2007, 2008, 2014, 2017 and 2022.
- Bear years are mixed: 2008 +0.02, 2011 −0.74, 2015 −0.30, 2016 −0.04, 2018 −0.21, 2020 −0.62, 2022 +0.39.

**By SPY regime (H1).**

| regime | MINE | VERIFY | HOLDOUT |
|---|---|---|---|
| SPY↑ calm | +0.03 | +0.19 | +0.02 |
| SPY↓ volatile | −0.77 | −0.78 | −0.32 |

H1 is worst in volatile bear tapes: a rising short curve there is a bounce that fails.

**Post-hoc (not tested, forward candidates only).**
- H2 (the bend over plain ↑↑) is positive in SPY↓-volatile in all three windows: +0.13 / +0.37 / +0.69.
- H2 is also positive when the 128-bar curve is ↓: +0.15.
- Both are small (< 0.7 pp) and the cells are thin.

**Descriptive.**
- PARA12 alone: −0.15 / −0.02 / −0.16 (MINE / VERIFY / HOLDOUT).
- PARA32 alone: −0.16 / −0.01 / −0.22.
- UU without the bend: −0.25 / −0.12 / −0.18.

Every "short curves rising" state sits slightly below the matched set. This is the same fade-strength law as FURIE_X4_V1 and FURIE_EMA_X_V1.

**NVCT** (the selection ticker) had no eligible Book21 rows in these windows, so it gives no reference.

**Deviation from SPEC.** SPEC planned to take the SPY regime from "the frame's SPY series", but the Book21 frame has no ETFs.
- SPY therefore comes from the series research_out/wick_trap_v1 uses: the 1h last bar per day up to 2021, then the app DuckDB read-only after that.
- The first 200 SPY days are left as regime-unknown (EMA200 warm-up).
- This affects only the descriptive regime table, not the verdict.

**Lesson.** On the chart, the dashed parabola marks a V-bottom in hindsight. Across the universe, two up-bending short curves are a slightly losing state, and they lose most in volatile bear markets.
