# TURN_ACTS_V1 — sealed spec (2026-11-10)

**Question.** At the end of a ≥ 10 % slide, does the *order* of a turn add anything over a plain spring? Side +.

- **H1:** a spring preceded by exhaustion in the 5 bars before it (★), against a plain spring.
- **H2:** a spring on big volume (⚡), against a plain spring.
- **H3:** a big-volume answer within 5 bars while the spring low holds, against springs that held 5 bars with no answer.

**Why.** This comes from the user's 2-3-week dramaturgy idea and the TURN_DRAMATURGY case study (58 large caps, 2023-26; descriptive and outcome-defined). Prior work in this area:
- TR_SPRING_V1 found a spring alone ≈ 0 over 20 years (0/3).
- SPRING_BO_RETEST_V1 was 0/2.
- The bottom-ID tests were all NULL.

2022-26 has been seen, so HOLDOUT is descriptive only.

**Events.** OHLCV only, causal, from features.py, on the stitched 1D frame for 2004-26.

| term | definition |
|---|---|
| rv | volume ÷ mean of the previous 20 bars |
| slide | 40-bar high ÷ low − 1 ≥ 10 % |
| exhaustion | slide, low within 3 % of the 20-bar low, rv ≥ 1.8 |
| spring | slide, low below the 10-bar low, close above it and in the upper half of the bar |
| ★ | exhaustion in t−5…t−1 |
| ⚡ | rv ≥ 1.8 on the spring bar |
| answer | the first rv ≥ 1.8 bar in s+1…s+5 before any low below the spring low |
| held_noans | 5 bars with the low held and no answer, stamped at s+5 |

VABS absorption is not in the 20-year frame, so exhaustion is measured by volume only. The app's 🎬 row also accepts VABS.

**Measure.** Book60 market-excess M (Book21: entry next open, 15 % stop, ATR×12 trail). Arm minus the control-kind mean in the same cell (year × price band × ATR quintile).

**Windows.**
- MINE 2004-12 and VERIFY 2013-21 decide.
- HOLDOUT 2022-26 is descriptive.
- The 60-bar horizon is purged.

k = 3, α = 0.0167 one-sided.

**First test.** STOP everything if either holds (final):
- the H1 contrast on MINE is < +0.10;
- ★ springs are > 80 % of all springs.

**Bar.** Per hypothesis, on 2004-21 pooled. SUPPORTED needs all of:
- Δ ≥ +0.19;
- block bound > 0 (mean block 20 days);
- Δ > 0 in MINE and in VERIFY;
- ≥ 200 days and ≥ 100 tickers.

WEAK: Δ ≥ +0.095 with day bound > 0. Else NULL.

**Action.** Nothing changes in the Brain, V4, the board or the 🎬 row. A SUPPORTED result becomes a forward-seal proposal to the user.
