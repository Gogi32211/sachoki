# FURIE_U64_V1 — 0/2 STOP (seal d4974a2c17240b66)

**Verdict: the "long U-turn" is a faint tilt, not an edge.** The bend adds nothing over a plainly falling 64-bar curve.

The first test's overlap check passed: U64 is 38.8 % of the falling-64 bars in MINE.

| arm | MINE | VERIFY | HOLDOUT | MINE+VERIFY | years + | block bound | verdict |
|---|---|---|---|---|---|---|---|
| H1 U64, A2 | +0.12 | +0.09 | −0.06 | +0.10 | 14/18 | +0.02 | STOP (MINE < +0.25) |
| H1 trend-adjusted (TA) | +0.12 | +0.06 | −0.05 | +0.09 | — | — | — |
| H2 bend over plain fall (CA) | +0.02 | +0.09 | +0.07 | +0.06 | 9/18 | −0.05 | STOP |

Events: 308,163 in MINE+VERIFY, on 4,383 days across 8,662 tickers. The median A2 is about −1.7.

**By year (H1).**
- The sign is positive in 14/18 years of 2004-21, but the size stays below +0.45.
- Bear years: 2008 +0.21, 2011 +0.16, 2015 −0.07, 2016 −0.03, 2018 +0.26, 2020 −0.05, 2022 +0.23.
- **It faded in 2023-26:** −0.14, −0.48, −0.53, −0.30.

**By SPY regime (H1).** SPY↓-volatile is the best cell in MINE (+0.18) and in VERIFY (+0.28). In HOLDOUT it is −0.08, so it did not hold out of sample.

**Descriptive (post-hoc; none of this changes the verdict).**
- **No dose-response.** The strongest-bend tercile is the worst one (−0.07 / −0.00 / −0.65), so "more bend" is not better.
- **Deep falls are bad.** s64 < −1.5 gives −0.98 / −0.13 / −1.95.
- **Short curves inside U64:**
  - 12↑ and 32↑ (rising) give **−0.30 / −0.20 / −0.27**, negative in all three windows. This is the fade-strength law again and matches FURIE_PARABOLA_V1. It is a candidate veto for the forward period only.
  - 12↓ and 32↓ give +0.17 / 0.00 / −0.16.
- **Knowing the turn would be worth a lot, but that knowledge is NOT tradeable.** It looks at the next 10 bars:
  - U64 followed by the 64 slope actually turning up within 10 bars: +0.70 / +0.84 / +0.78;
  - not turning: −5.2 / −6.3 / −6.6.
  - The curve's state on the day cannot tell the two apart.
- **AMD (the selection ticker) on its own:** U64 gave −4.65 in MINE, +12.5 in VERIFY and +10.6 in HOLDOUT. Even on AMD it was not a stable pattern.

**Lesson.** On a winner the long curve's bottoming looks like a signal. Across the universe it is a slightly-positive oversold tilt, the same small +0.1 that "64 falling" carries anyway. That tilt has turned negative since 2023. What made AMD and CAR special is that the turn actually happened, and that is visible only afterwards.
