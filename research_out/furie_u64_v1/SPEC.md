# FURIE_U64_V1 — sealed 2026-11-07

**Question.** Before the big moves in AMD (2026-03-27 … 04-06) and CAR (2026-02-23 … 03-03), the 〰 FURIE 64-bar curve was still
falling but already bending up: the decline was decelerating. Its slope then crossed zero (AMD 04-07, CAR 03-04). Over the same
window the short curves (12, 32) flipped every day. The study tests two hypotheses:
- **H1.** Does the "long U-turn" pay over the next 60 bars?
- **H2.** Does the bend add anything over a 64-bar curve that is falling but not bending up? That falling state is the +0.2 "↓" family from FURIE_X4_V1.

**Mechanism.** It buys a dip whose selling is tiring, which fits the project's fade-strength law. It does not chase strength.

**Features** (`features.py`, no outcomes, causal fit on closes t−N+1..t). For N ∈ {12, 32, 64, 128}:
- s_N = end slope;
- k_N = end curvature (fit[t] − 2·fit[t−1] + fit[t−2]).

**Definitions.**
- U64: s64 ≤ −0.05 and k64 > +0.01.
- D64_PLAIN: s64 ≤ −0.05 and k64 ≤ +0.01.

**Hypotheses.** AMD, CAR and NVCT are excluded. Events use a 20-bar cooldown per ticker. k = 2, α = 0.025.

| | measure | side |
|---|---|---|
| H1_U64 | A2, plus the trend condition (TA vs same-date same-128-arrow) | + |
| H2_BEND_OVER_DOWN | CA = A2 − same-date mean A2 of D64_PLAIN bars | + |

**First test.**
- STOP both if U64 covers more than 80 % of the falling-64 bars in MINE.
- Otherwise, STOP a hypothesis whose MINE mean is below +0.25.

**Windows.**
- MINE: 2004-12.
- VERIFY: 2013-21.
- HOLDOUT: 2022-26, descriptive only.

**Bar.** Standard verdict_v2:
- **SUPPORTED** needs all of: ≥ +0.5 pp; block bound > 0; MINE and VERIFY > 0; ≥ 12/18 years positive; max year share ≤ 0.25; ≥ 200 days; ≥ 100 tickers.
- **WEAK** = ≥ +0.3 pp with the day-cluster bound > 0.
- H1 also needs the trend condition. Without it the result is **TREND_ONLY**.

**Reported but not deciding.**
- By year 2004-26, with bear years flagged.
- SPY regime (4 cells × window). SPY prices come from the same source as FURIE_PARABOLA_V1.
- k64 terciles (plateau check).
- s64 depth buckets.
- Split by the 128-bar arrow and by k128.
- 12/32 state.
- Price bands.
- AMD and CAR on their own.
- "s64 turns positive within 10 bars". This one uses future bars, so it is descriptive only and not tradeable.
