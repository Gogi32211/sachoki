# FURIE_PARABOLA_V1 — sealed 2026-11-07

**Question.** The user looked at NVCT on 2026-06-09 and 06-10. On those bars the 〰 FURIE 12-bar and 32-bar fitted curves were
both bending upward ("same-side parabolas"), and the rally followed. The test asks two things:
- **H1:** when both short curves are an up-bending parabola at bar t, do the next 60 bars beat the matched opportunity set?
- **H2:** does the *bend* add anything over the two curves simply rising?

**Why it is new.** Earlier FURIE studies measured:
- FURIE_X4_V1 (0/2): end-slope arrows and σ.
- FURIE_EMA_X_V1 (0/6): curve × EMA crosses.

None of them measured curvature.

**Causality.** Each curve is fitted to closes t−N+1..t only, so it is a point-in-time feature. The chart's dashed continuation
is the same formula extended forward. Entry is at the next open (Book21).

**Features** (`features.py`, no outcomes). For N ∈ {12, 32, 128}, the BIC-best `backend/furie.py` formula gives:
- end slope s_N = fit[t] − fit[t−1], in 100·ln units;
- end curvature k_N = fit[t] − 2·fit[t−1] + fit[t−2].

Parity checks:
- slope must be exact against `furie.describe`;
- curvature sign must match against `furie.fit_segment`.

**Definitions.**
- PARA_N = s_N ≥ +0.05 and k_N > +0.01.
- UU = s12 ≥ +0.05 and s32 ≥ +0.05.

**Arms** (20-bar cooldown per ticker; NVCT excluded):

| | events | measure | side |
|---|---|---|---|
| H1_PARA2 | PARA_12 ∧ PARA_32 | A2 (+ trend control TA, same date and same 128-bar arrow) | + |
| H2_BEND_OVER_UU | same events | CA = A2 − same-date mean A2 of UU bars without the double bend | + |

k = 2, α = 0.025 one-sided.

**First test.**
- If more than 80 % of MINE UU bars are also PARA2, STOP both: the bend is then just the slope.
- Otherwise, STOP a hypothesis whose MINE mean (A2 for H1, CA for H2) is below +0.25.

**Windows.**
- MINE: 2004-12.
- VERIFY: 2013-21.
- HOLDOUT: 2022-26, descriptive only (the idea was seen in 2026).

**Bar.** verdict_v2 on MINE+VERIFY:
- SUPPORTED needs all of: mean ≥ +0.5 pp; block bound > 0; MINE and VERIFY both > 0; ≥ 12/18 years positive; max year share ≤ 0.25; ≥ 200 days; ≥ 100 tickers.
- WEAK = mean ≥ +0.3 with the day-cluster bound > 0.
- H1 also needs the trend condition, otherwise it is TREND_ONLY.

**By year and regime** (required — user: "bear markets behave differently"):
- a table for every year 2004-26;
- SPY regime with 4 cells (above or below EMA200 × calm or volatile, from the 20-day stdev against its 2004-21 median) per window;
- bear years flagged: 2008, 2011, 2015, 2016, 2018, 2020, 2022.

This part is descriptive. It explains the verdict and does not change it.
