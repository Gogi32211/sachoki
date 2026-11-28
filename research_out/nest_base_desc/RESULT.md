# NEST_BASE_DESC — impulse → big base → contraction at the floor (AMD Nov 2025 – Mar 2026), 20 years, descriptive

**Design.** The definitions were committed (176f2882) before the run.

**Universe.** Liquid-500. M20 / M60 = excess over the same-day L500 mean.

**AMD check.** NEST fires 2026-03-11 … 04-07; the first day is 03-11. All four conditions are true on 03-16 and 03-31.

## Result: NEST ≈ market

| arm | M20 2004-12 | M20 2013-21 | M20 2022-26 | M60 (same windows) |
|---|---|---|---|---|
| **NEST (all 4)** | +0.16 [+0.01, +0.31] | +0.01 | +0.11 | −0.18 / −0.39 / +0.75 |
| NEST first day | +0.04 | −0.08 | +0.06 | −0.19 / −0.19 / +0.77 |
| NEST with the upper half | −0.10 | +0.05 | −0.04 | |
| IMP alone | +0.03 | +0.14 | +0.30 | +0.23 / +0.44 / +0.84 |
| without contraction (IMP ∧ BASE ∧ LOW ∧ ¬CONTR) | −0.39 | −0.06 | −0.74 | |
| without impulse (BASE ∧ CONTR ∧ LOW ∧ ¬IMP) | −0.06 | −0.49 | −0.40 | −0.85 / −1.50 / −1.55 |

NEST covers 3.6 % of L500 rows: 104k rows on about 840 tickers.

## Notes

- **Each condition removes losers, but together they reach only the market.**
  - Contraction adds +0.55 / +0.07 / +0.85: a stock in the lower half of a wide post-impulse base that is still swinging wide keeps lagging.
  - The impulse adds +0.22 / +0.50 / +0.51: the same base without a prior run lags.
- **Price band.** NEST is positive below $89 (<$21 +0.7; $21-89 +0.2 / +0.6 / +0.6) and negative at ≥ $89 (−0.40 / −0.42 / 0.00). AMD was about $200.
- **Status.** The AMD shape is described correctly but does not predict on 20 years. It is not a buy signal, and no seal is proposed.

## NEST_BREAKOUT_DESC — the breakout day (definitions committed 9e5b750e before the run)

**Definition.** BO = first close above the prior 25-day high. The context is read on t−1, or on t−1..t−5 (NEST5).

**AMD.** BO ∧ NEST on 2026-03-25 and 04-08; 04-14 is NEST5 only.

| arm | 2004-12 | 2013-21 | 2022-26 | M60 2004-12 / 2013-21 / 2022-26 |
|---|---|---|---|---|
| every BO | −0.51 | −0.31 | −0.43 | −0.72 / −0.42 / −1.17 |
| **BO ∧ NEST5** | **−0.86** [−1.29, −0.46] | **−0.54** | +0.40 | −1.31 / −0.70 / +1.22 |
| BO ∧ NEST(t−1) | −0.80 | −0.76 | +0.38 | |
| BO ∧ contraction only | −0.36 | −0.13 | −0.34 | |
| BO ∧ base without impulse | −0.99 | −0.47 | −0.10 | −1.61 / −1.07 / −2.05 |
| BO ∧ NEST5 · SPY up | −0.56 | −0.49 | +0.84 | |
| BO ∧ NEST5 · SPY down | −2.18 | −1.28 | −1.62 | |
| BO ∧ NEST5 · volume ≥ 1.5× | +0.03 | −0.49 | +0.07 | |
| BO ∧ NEST5 · volume < 1.5× | −1.13 | −0.53 | +0.60 | |
| BO ∧ NEST5 · ≥ $89 | −0.64 | −0.70 | +0.75 | |

**Read.**

- **Buying the breakout day lags.** It is worse than buying inside the contraction (NEST state +0.16 / +0.01 / +0.11). This repeats the old law: pullback beats strength-chase.
- **2022-26 is the only window where the NEST breakout pays.** It does so in the SPY up-regime: +0.84, M60 +2.2. This matches the momentum era already noted (regime timing: dip-vs-momentum flips 2021-23 → 2024-26).
- **A breakout in a down-regime is the worst cell:** −1.3..−2.2.
- **Low volume makes it worse** in 2004-12 (0/9 years).
