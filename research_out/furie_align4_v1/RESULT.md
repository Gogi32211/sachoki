# FURIE_ALIGN4_V1 — 0/2 STOP (seal e640da58ff5c9fbc)

**Verdict.** The first ↑↑↑↑ bar of the FURIE ×4 row (the transition) is mildly NEGATIVE, the same as the state. The observable completion of the 64-bar U-turn does not rescue it.

| arm | MINE | VERIFY | HOLDOUT | MINE+VERIFY | TA (M/V/H) | years + | block bound | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 TR, first ↑↑↑↑ | −0.19 | −0.15 | +0.02 | −0.17 | −0.01 / −0.16 / −0.17 | 4/18 | −0.27 | STOP |
| H2 TURN64 (64 was ↓ in the prior 10 bars) | −0.17 | −0.18 | −0.02 | −0.17 | +0.02 / −0.20 / −0.21 | 5/18 | −0.28 | STOP |

Events: 263,895 in MINE+VERIFY, on 4,367 days across 8,496 tickers. AMD, CAR and NVCT are excluded. H2 covers 78 % of TR, so it is close to the same set.

**State vs transition vs development (descriptive).**
- **The state flickers.** The median ↑↑↑↑ run lasts 2 bars, and only 13 % last 5 bars or more. That gives 250k "first bars" in MINE against 627k state bars.
- State (any ↑↑↑↑ bar) −0.21 / −0.01 / +0.19. Transition −0.19 / −0.15 / +0.02. Stale (held ≥ 5 bars) −0.05 / −0.09 / +0.12. Moment over stale (same date): day-mean +0.23 / +0.07 / +0.64, but the event mean is −0.08 / +0.10 / −0.07, so the sign is inconsistent.
- **Development (tradeable delayed entry at t+k while ↑↑↑↑ holds).** t+1 −0.16 / −0.14 / +0.04, t+2 −0.20 / −0.05 / +0.04, t+3 −0.10 / −0.03 / −0.00, t+5 +0.02 / +0.01 / +0.21. Waiting only moves the result toward zero; it never turns it into a gain.
- **Source (previous bar's arrows).**
  - ↑↓↑↑ → ↑↑↑↑ (the 32 curve flips last) −0.37 / −0.47 / −0.31, negative in all windows.
  - ↑↑↓↑ −0.21 / −0.19 / −0.23.
  - ↑↑↑→ +0.07 / −0.05 / +0.10.
- **Post-hoc only.** 3 arrows ↓ on t−1, then all ↑ in one bar: +0.52 / +0.57 / +0.23, n 2.3k / 2.6k / 1.6k, but the median is −1.8 / −2.6 / −4.0, so the result rests on a tail. This is a candidate for a new test only.
- **By year.** 4/18 years are positive. Bear years: 2008 +0.14, 2011 −0.23, 2015 −0.06, 2016 −0.80, 2018 −0.27, 2020 −0.93, 2022 −0.08.
- **By SPY regime.**
  - SPY↑ calm is the only cell near zero or positive: +0.03 / +0.05 / +0.11.
  - SPY↓ regimes are the worst: MINE −0.83 / −0.73, VERIFY −0.21 / −1.46.
- **Price bands.** All bands are about −0.1 to −0.2.

**Lesson.** All four curves agreeing upward is a chase signal. The alignment arrives after the move, and the ↑↑↑↑ state is unstable (2 bars). This is the fade-strength law once more. The FURIE family stays CLOSED, now 5 nulls: X4, EMA_X, PARABOLA, U64, ALIGN4.
