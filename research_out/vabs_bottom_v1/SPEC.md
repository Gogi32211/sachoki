# VABS_BOTTOM_V1 — sealed 2026-11-05 (Protocol v2.1)

**Question.** (user, after WICK_WP_CTX_V1 0/6) VABS NS / ND were interesting at the bottom. Do they beat other bottom bars,
does WP↑ add to them, and does the sequence ND · WP↑ · ND (ND on the first and last bar) carry an edge?

**Inputs** (features.py, no outcomes): NS / ND = app `vabs_engine.compute_vabs`; WP↑ / WP↓ = app `wick_engine.compute_wick`;
bottom `rev` = min(low[t-1], low[t]) is the lowest low of t-19..t (WICK_WP_CTX_V1). First 25 bars per ticker dropped.

**Hypotheses (k = 6, α = 0.05/6 one-sided, all side +).** Every arm has a 20-bar cooldown per ticker.
| | arm (bar t) | control |
|---|---|---|
| H1 | rev & NS | rev without NS |
| H2 | rev & ND (user's side; VSA says −, read descriptively) | rev without ND |
| H3 | rev & NS & WP↑ on t or t-1 | rev & NS without WP↑ |
| H4 | rev & ND & WP↑ on t or t-1 | rev & ND without WP↑ |
| H5 | ND[t-2] · WP↑[t-1] · ND[t] | all bars without the sequence |
| H6 | the sequence with rev on any of t-2..t | rev bars (t-2..t) without the sequence |

**Measure** PC = A2 − same-date mean A2 of the control. **First test.** MINE PC < +0.25 → STOP.
**Bar.** verdict_v2 on PC (≥ +0.5, block bound, MINE & VERIFY > 0, ≥ 12/18 years, max year share ≤ 0.25, ≥ 200 days,
≥ 100 tickers; WEAK ≥ +0.3 & day bound). HOLDOUT 2022-26 descriptive. Descriptive: the exact screenshot sequence
(WP↓ on both ND bars), ND at bottom on the veto side, own A2 of rev / NS / ND, price bands.
