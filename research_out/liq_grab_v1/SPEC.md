# LIQ_GRAB_V1 — sealed 2026-11-26 (Protocol v3)

**Question.** A liquidity grab of a *key* level: the bar's low pierces a support that was tested ≥ 2 times
(25-bar low of bars i-27..i-3, touches within 1 %) by at most 0.5 ATR, and the bar closes back above the level.
Does buying it (next open, Book60) beat the same-day market, and does the pierce add anything over simply
reaching the same kind of level without piercing it?

**Arms (features.py, causal, 1D stitched frame 2004-26).**
- `grab` — fresh (level not pierced on the two prior bars, prior bar low > S + 0.25 ATR), key, 0 < depth ≤ 0.5 ATR, close > S.
- `touch` — fresh, key, S ≤ low ≤ S + 0.25 ATR, close > S (control for H2).
- descriptive: grab_mid (0.5–1 ATR), grab_deep (> 1 ATR), breakdown (pierced, close ≤ S), each also non-key.

**Tests (k = 2, α = 0.025 one-sided).**
- H1: key grab, M = Book60 − same-day market mean, side +.
- H2: key grab − key touch, side +.

**First test.** STOP for both if > 80 % of MINE key grabs are also Spring / D+L1 fires (features.out: 0.25 % → passes).
Then per hypothesis STOP if the MINE value < +0.19.

**Bar.** H1 SUPPORTED = verdict_v3 on 2004-21 pooled (≥ +0.19, block bound > 0, ≥ 200 days, ≥ 100 tickers) and
M > 0 in MINE and VERIFY. H2 SUPPORTED = pooled difference ≥ +0.19, joint block bound > 0, positive in both halves,
both arms ≥ 200 days / 100 tickers; WEAK = ≥ +0.095 with day-cluster bound > 0. 2022-26 descriptive only.

**Seen before.** 2026-07-15 sweep.py on 2021-26 (not sealed): raw sweep med +0.33, adds nothing over Spring/D+L1,
deep wick hurts. 20 y: Spring +0.14, D+L1 −0.07. Event counts and the overlap were printed before the seal; no outcome.

**Action.** None on Brain / V4 / chart. SUPPORTED → forward seal / chip proposal to the user.
