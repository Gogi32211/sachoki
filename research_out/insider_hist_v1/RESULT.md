# INSIDER_HIST_V1 — RESULT (run 2026-11-01, spec ce6e056)

Data: 309,792 open-market purchase filings by officers / directors 2006-2026 Q1 (234,298 on the liquid frame); 777,173 sale filings.
T0 passed on I1 alone (MINE SX +0.40); **every main test is NULL.**

| candidate | SX MINE / VERIFY / HOLDOUT (size-matched, pp) | MV | block bound | years + | same stock, random days (placebo, MINE) |
|---|---|---|---|---|---|
| I1 cluster (≥ 2 insiders, ≥ $100k / 30 d) | +0.40 / −0.15 / −0.39 | +0.07 | −0.57 | 10/16 | −1.00 |
| I2 CEO / CFO ≥ $50k | +0.16 / −0.31 / −0.78 | −0.13 | −0.75 | 10/16 | −0.84 |
| I3 big (≥ $1M or +10 % holding) | +0.14 / −0.25 / −0.49 | −0.07 | −0.64 | 8/16 | −0.69 |
| I4 dip buy (≥ 20 % below 52-w high) | −0.25 / −1.03 / −0.81 | −0.70 | −1.58 | 5/16 | −1.78 |
| H5 booster in the pool (cluster ≤ 30 d) | flagged − same-day others: −0.28 / −0.35 | −0.32 | −0.94 | — | — |

Reading:
- Against comparable stocks (same day × ADV quintile × price band × ATR quintile) insider buying adds nothing after 2012, and buying
  into a deep drawdown (I4) is clearly worse.
- Descriptive, not judged: the stocks insiders buy are weak in general — the same tickers on random other days sit −0.7..−1.8 below
  their size cell. Relative to that, the insider-purchase days are better (I1 +1.4 in MINE) — insiders pick better moments in a
  weak name, but not a name that beats the market. That is not tradable as a long edge.
- Big insider SELLS were followed by stocks that beat their cell (VERIFY +0.95, HOLDOUT +0.51; descriptive) — insiders sell into strength.
- Inside our pool a recent insider cluster marks WORSE candidates (−0.32), not better.
The 2027-06-01 insider forward read stays as sealed. Nothing changes in the Brain.
