# STATE_LEVEL_FAIR_V1 · addendum V15 — does 💥15m add to the daily state over the fair (level) baseline? (sealed 2026-10-29, before any outcome)

User 2026-10-29: "ki, gaushvi 💥15m-zec samartliani testi". Same cohort, targets, model, bootstrap and bar as SPEC.md.

## 💥15m features (identical formulas to main.api_bar_signals / lib/vol15.js)
Source: Massive 1m archive (intraday_1m/A ≤ 2021, B ≥ 2022), regular session 09:30–16:00 America/New_York, summed into 15-min
blocks from 09:30; blocks with volume > 0; a day needs ≥ 3 blocks. mid = mean of all blocks except the first and the last.
O = first / mid · C = last / mid · M = max(middle blocks) / mid · Δ = r1(M) − r1(C) · ΔO = r1(O) − r1(M) (r1 = round to 0.1).
crel = C / median C of the previous 60 sessions (min 40) · oq / mq = 70th pct of O / M over the previous 120 sessions (min 60).
zone (15m rules): b = O ≥ 4.5 & M ≥ 3 & (crel < 0.8, or C < 4 without a norm) · r = O ≥ oq & M ≥ mq & crel < 0.8 · f = Δ ≥ 0 & not gold & crel < 0.8
· gold flag = |Δ| ≤ 0.8 & |ΔO| ≤ 0.8. V15 = {O, M, C, Δ, ΔO, crel, zone, gold}; v15_available goes into the common columns of ALL variants.
Source check (before modelling): on the 2022-26 cohort rows of 300 random tickers, 1m-derived O / M / C vs the app's 15m DB:
share within ±0.1 reported; if < 90 % for any of the three → report, and note the source difference in the verdict.

## Fits per target: D, D+V15, DL, DL+V15.  Contrasts: orig_15m_gain = (D+V15) − D · fair_15m_gain = (DL+V15) − DL (primary).
Bar (unchanged): fair gain ≥ +0.01 in both eras and positive in ≥ 80 % of test years. k = 6 (one per target).
Prediction stated now: fair 15m gain ≤ +0.003 on all six. Descriptive recognition only; V1 and the app untouched.
