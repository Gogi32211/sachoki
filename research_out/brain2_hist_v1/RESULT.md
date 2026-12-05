# BRAIN2_HIST_V1 — result (seal 29d3a7beea495337)

**0/2 — STOPPED by the first test. Brain2 is not built.** H1 VERIFY +0.126 pp < +0.19; H2 account FAIL (descriptive).

| | MINE 2008-02..12 (descriptive) | VERIFY 2013-01..2021-09 (decides) |
|---|---|---|
| **H1** B2 ticker-day M2 − same-day B1 mean | **+0.21** (median −1.32), block +0.06, 3/5 yrs | **+0.126** (median −0.93), block −0.003, day +0.058, 6/9 yrs → STOP |
| H1 eras | 2008-12 works | 2013-17 +0.23 works · 2018-21 −0.04 flat |
| H1 B2-only / shared with B1 | +0.45 / −0.01 | +0.16 / +0.09 |
| H1 bands <21 / 21-89 / ≥89 | +0.83 / +0.08 / −1.59 | +0.33 / +0.19 / −0.45 |
| **H2** Sharpe B1 / **B2** | 0.01 / 0.08 | 0.28 / **0.30** |
| CAGR B1 / B2, maxDD B1 / B2 | −3.2 / −0.8 %, −50 / −56 % | 3.6 / 4.0 %, −36 / −56 % |
| VOLTGT_SPY Sharpe / CAGR / DD | 0.28 / 3.2 % / −30 % | **0.96 / 11.8 % / −17 %** |
| SPY price Sharpe / CAGR | 0.16 / 0.7 % | 0.84 / 13.5 % |
| daily diff B2 − B1 (bound) | +0.7 bp (−4.2) | +0.2 bp (−3.2) → FAIL |

Descriptive:
- B2 random-order placebo (20 seeds, VERIFY) Sharpe p10 / median / p90 = 0.09 / 0.26 / 0.48 → the F6 ordering (0.30) adds nothing over random.
- B2_KALMAN (ordered by the Kalman factor-free belief): VERIFY Sharpe 0.56, CAGR 8.5 % (above placebo p90) but MINE −0.13 / −6.0 % (worst arm) → inconsistent; post-hoc, not a candidate.
- Total-return benchmarks VERIFY: VOLTGT_SPY TR Sharpe 1.11, SPY TR 0.96.
- Brain2 eligible setups 40-56 per year (2021: 42, incl. Coil-Floor, T1/T3-RS-Dip, L43-TRIPLE family, Spring family, QZ-Capit🏆RS, D+L1🏆RS).

Notes:
- The Analytics knowledge does pick slightly better fires (+0.13 VERIFY, +0.21 MINE; mostly the fires Brain1 does not take, <$89), but the effect lives in 2008-17 and is flat 2018-21.
- It does not become an account edge: every stock-signal account (B1, B2, B2_KALMAN, random) stays far below the vol-managed SPY (0.96) — the same wall as CORE_ACCOUNT_HIST_V1, MARKET_NEUTRAL_HIST_V1 and LARGECAP_HIST_V1: the bottleneck is the 10-slot structure and market beta, not setup knowledge.
