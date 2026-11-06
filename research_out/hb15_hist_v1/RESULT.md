# HB15_HIST_V1 — 0/2: both STOP at the first test (seal 282d9374ff204d41)

Data contract PASS (1m-built day-min 15m RSI vs the app cache, 2021-08..12: 209,399 days, 99.9 % within 3 pts, trigger Jaccard 0.983).
194,483 HB15 events 2004-21 (148,001 Book21-eligible).

| test | MINE Δ (p, years) | VERIFY Δ (p, years) | pooled mean / block bound / years / max share | verdict |
|---|---|---|---|---|
| H1 HB15 | +0.16 (0.073, 5/9) — w/o top-20 +0.05 | +0.34 (0.002, 7/9) | +0.25 / +0.09 / 12/18 / 0.19 | **STOP** (MINE < +0.25) |
| H2 HB15 ∧ ATR q5 | +0.07 (0.41, 5/9) — w/o top-20 −0.51 | +2.18 (0.0002, 8/9) | +1.10 / +0.23 / 13/18 / 0.37 | **STOP** (MINE < +0.25) |

Years H2: 2004 +1.79 · 05 +2.00 · 06 −0.16 · 07 +1.32 · 08 +0.27 · 09 −1.66 · 10 +0.90 · 11 −0.13 · 12 −0.22 | 13 +0.63 · 14 +0.98 ·
15 +1.50 · 16 −1.78 · 17 +0.82 · 18 +0.27 · 19 +3.21 · 20 +3.33 · 21 +3.44.

Descriptive:
- **C1 — the 15m trigger adds nothing over its own daily context**: HB15 vs the same context without the 15m dip MINE +0.08 (p 0.18),
  VERIFY −0.04 (p 0.67). The context alone (close > EMA200, RSI 40-60, ≤ 15 % off the 20-day high, green) vs the rest: MINE +0.10,
  VERIFY +0.44 (p 0.0002, 7/9) — what HB15 earns in 2013-21 is the high-base context, not the intraday dip.
- HB15 ∧ ATR q1-4: MINE +0.17, VERIFY +0.18.
- H2 is an era effect: ≈ 0 in 2004-12 (and negative without the top-20 names), strong from 2019 on (+3.2..+3.4), matching the
  2021-26 console read (+4.36, in-sample). Medians stay negative (arm −4.7 vs base −6.3 in VERIFY): tail-paid.
Post-hoc only — nothing here can be promoted; a forward read of the same definition is the only legitimate next step.
