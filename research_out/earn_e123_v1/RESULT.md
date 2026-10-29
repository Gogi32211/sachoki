# EARN_E123_V1 — result (sealed SPEC d4bbd04 · stage 1 7eecde4 · one run 2026-10-29)

Frame: bars_hist_2026.parquet (≤ 2021 equal to bars_hist on 100 % of rows). Book2 A2, MINE+VERIFY 2013-2023 purged, α 0.01 one-sided, years ≥ 8/11.
Cuts frozen on MINE variables: AR p90 = 2.95 ATR · SUE p80 = 1.10 · SUE p20 = −0.58. Events: HIGH 172,391 of 172,870 mapped.

| test | mean A2 | block bound | years | verdict | HOLDOUT 2024-26 (descr.) |
|---|---|---|---|---|---|
| E1 reaction ≥ p90, entry R+1 | **+1.46** | +0.75 | 11/11 | **SUPPORTED** | +0.41 (day bound −0.70) |
| E1s E1 − same-size non-earnings shock | +2.12 (+1.46 vs −0.66) | +0.42 | 10/11 | WEAK (2022 = 43 % of yearly sum) | +3.58 |
| E2 held − not held, entry R+2 | +0.29 | −0.81 | 5/11 | NULL | +1.84 |
| E3a SUE ≥ p80 & AR ≤ 0 | +0.75 | +0.015 | 9/11 | SUPPORTED by rule | −0.74 |
| E3b SUE ≤ p20 & AR ≥ 0 (claimed lag) | +0.63 (wrong side) | — | 4/11 | NULL | −2.13 |

## Magnitude audit (AUDIT.json, descriptive, after the run; no verdict changed)
- **E1 holds**:
  - It is a right-tail edge: median −0.25 and win 49 %.
  - It survives trimming (1/99 trim +1.19), dropping the top-20 tickers (+0.90) and +50 bp of extra cost (+0.96).
  - The cut neighbourhood is monotone (p80 +1.09 · p85 +1.18 · p90 +1.46 · p95 +1.55 · p97.5 +2.17; 10-11/11 years each).
  - It holds in every price band. AMC +1.78 vs BMO +0.49.
  - The survivorship-restricted control (A2u) gives +1.32.
  - HOLDOUT is compressed to +0.41.
- **E3a does NOT hold**: median −1.0, drop top-20 → +0.13, +50 bp → +0.25, A2u +0.55 (day bound −0.06), HOLDOUT −0.74, MEDIUM +0.36. It is a rule pass carried by a few tickers (KOD, MEDP, RH, TTOO …). Read it as not usable.
- **E3b's positive sign is tail-made**: drop top-20 → −0.13. It is not a candidate.
- **Non-earnings shocks of the same size**: −0.66, VERIFY −2.23, HOLDOUT −3.17. This repeats the fade-strength law. Earnings are the exception where strength continues.
- **All HIGH events by AR band** (MINE+VERIFY): ≤ −3 +0.16 · −3..−1.5 +0.51 · −1.5..−0.5 +0.38 · ±0.5 +0.10 · 0.5..1.5 +0.69 · 1.5..3 +0.70 · 3..5 +1.05 · > 5 +2.20.

Consequence per SPEC: E1 (and, by rule, E3a) enter INTERACTION_FAMILY_PREREG. Brain / UI use is the user's decision; nothing is wired.
