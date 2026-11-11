# VOL_SIZE_V1 — RESULT: 0/2 (both first-test STOP) — equal weight stays   seal 53b79a1f4e0ed89b

Account medians over 50 paired runs (Edge book, 10 slots, Book exit). Δ = arm − BASE (equal weight).

| arm | window | Sharpe arm / BASE | ΔSharpe | runs better | maxDD arm / BASE | CAGR arm / BASE |
|---|---|---|---|---|---|---|
| H1 HAR inverse-vol | MINE 2004-12 | 0.078 / 0.086 | **+0.009** → STOP | 30/50 | −66.0 / −66.5 | −0.70 / −0.69 |
| | VERIFY 2013-21 | 0.261 / 0.186 | +0.056 | 37/50 | −46.3 / −48.9 | 3.16 / 1.73 |
| | 2022-26 prod | 0.204 / 0.239 | −0.039 | 18/50 | −28.7 / −31.4 | 2.09 / 2.83 |
| H2 ATR14 inverse-vol | MINE | 0.095 / 0.086 | **−0.007** → STOP | 22/50 | −65.9 / −66.5 | −0.36 / −0.69 |
| | VERIFY | 0.286 / 0.186 | +0.042 | 33/50 | −44.6 / −48.9 | 3.51 / 1.73 |
| | 2022-26 prod | 0.238 / 0.239 | −0.003 | 25/50 | −28.4 / −31.4 | 2.73 / 2.83 |

- Per-position inverse-vol sizing changes the account by noise: the Sharpe changes sit inside the same-day permutation placebo
  (HAR MINE +0.004 vs p90 +0.035, VERIFY +0.039 vs +0.040; ATR VERIFY +0.066 vs +0.070). Drawdowns 1-4 pp shallower everywhere —
  a small insurance effect, no return.
- HAR forecasts volatility far better than a scaled ATR (QLIKE 0.18 vs 9.2 on 2009-12 — the ATR scale fit is crude, only relative
  values enter the weights), but the HAR weights barely move (mean 1.05; 0.9 % at the 0.5 floor, 0.2 % at the 2× cap): the Edge
  candidates of a day are similar in volatility, so there is little to re-weight.
- The account itself stays weak (BASE Sharpe 0.09 / 0.19; MINE maxDD −66 %) — sizing is not where it is lost
  (see BRAIN_ACCOUNT_WATERFALL_V1: mass-fire days, universe vs SPY, costs).
