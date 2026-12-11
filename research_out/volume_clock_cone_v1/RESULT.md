# VOLUME_CLOCK_CONE_V1 — 0/2 NULL (seal `82edf68bec22bec0`, Protocol v3)

**Question.** Among 60-bar moves of the same calendar size (z_cal crossing ±1.5), does a QUIET move behave differently over the next Book60 trade than a LOUD one? QUIET = high rho = z_tau / z_cal on the Clark volume clock.

**Measure.** x = M(QUIET event) − the mean M of LOUD events in the same year × band × ATR-q × z_cal-q cell. Decision universe: liquid-500.

| test | side | MINE x | VERIFY x | HOLDOUT x (descr.) | pooled 04-21 | block bound | days / tickers | verdict |
|---|---|---|---|---|---|---|---|---|
| H1_UP_QUIET | + | -0.423 | +0.286 | +1.609 | +0.018 | -0.605 | 1829 / 1062 | **NULL** |
| H2_DN_QUIET | − | -0.718 | +0.256 | +0.810 | -0.233 | +0.836 | 1204 / 819 | **NULL** |

- **H1 (quiet up-moves continue).** First-test STOP. Quiet risers did WORSE in 2004-12 (−0.42), better in 2013-21 (+0.29) and 2022-26 (+1.61).
  - Pooled +0.02. Eras: 2004-07 +0.14 · 2008-12 -1.34 · 2013-17 +0.59 · 2018-21 -0.13.
- **H2 (quiet falls worse).** MINE is on the claimed side (−0.72), but VERIFY is against (+0.26) and the block bound is not beyond 0.
  - Full universe: pooled −0.46 → WEAK, only 2008-12 (descriptive).
  - Eras: 2004-07 -0.45 · 2008-12 -0.89 · 2013-17 -0.38 · 2018-21 +1.08.
- **Pattern (post-hoc).** The effect flips sign by era, on BOTH sides at once.
  - 2004-12: LOUD moves did better, up and down (x −0.42 / −0.72). That looks like the high-volume return premium (Gervais et al. 2001).
  - 2013-21 and 2022-26: QUIET moves did better on both sides (+0.29 / +0.26; HOLDOUT +1.61 / +0.81). That looks like Lee-Swaminathan.
  - Not a stable law. The era flip is post-hoc and would need its own sealed forward test.
- **Descriptive.**
  - rho vs 1/√(relative 60-bar volume): r = 0.6.
  - Down events overlap Washout / QZ-Capit fires (0-5 bars) at ~40 % in BOTH arms, so quiet vs loud does not separate capitulation.
- **Process note.** The test ran while the nightly update (lock) was running: 71 s, 75 % memory free, no interference seen.

**Conclusion.** The ⏱ panel stays a description (map). Neither the cone nor quiet vs loud carries a stable forward edge in 2004-21.
