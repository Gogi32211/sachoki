# SYSTEM_V1 — PARTIAL: H1 BETTER (vs the current Edge account) · H2 FAIL (vs SPY)

**Seal:** a938dd9abd9b565d

**Design.** 50 paired runs on the REGIME_EXPO_V1 engine. Medians are shown.

| | MINE 2004-12 Sharpe / CAGR / maxDD | VERIFY 2013-21 Sharpe / CAGR / maxDD | HOLDOUT 2022-26 Sharpe / CAGR / maxDD |
|---|---|---|---|
| **SYS** (vol-target · E1 first · CF only in SPY up-regime) | **0.233 / +2.6 % / −35.6 %** | **0.682 / +11.2 % / −26.9 %** | 0.136 / +0.8 % / −36.3 % |
| BASE (current Edge account, 30 setups, 10 slots) | 0.099 / −0.6 % / −67.4 % | 0.235 / +2.7 % / −50.2 % | 0.295 / +4.1 % / −30.6 % |
| SPY buy-and-hold | 0.236 / +2.8 % / −56.5 % | 0.878 / +14.0 % / −34.1 % | 0.561 / +8.7 % / −25.4 % |
| PLACEBO (random candidates, same count per day, vol-target) | 0.111 (p10-p90 −0.15..0.28) / +0.4 % / −46.7 % | 0.406 (0.08..0.61) / +5.9 % / −36.1 % | — |

## Verdicts

- **H1 BETTER.** SYS beats BASE in 44/50 runs in MINE and 50/50 in VERIFY. Median maxDD is better by 31 pp and 22 pp.
- **H2 FAIL.**
  - MINE: Sharpe 0.233 vs SPY 0.236, equal on Sharpe, but the drawdown is 21 pp smaller.
  - VERIFY: Sharpe 0.68 vs 0.88, CAGR 11.2 vs 14.0.
  - HOLDOUT 2022-26 is worse than both SPY and BASE.

## Layers, read from the remove-one arms (descriptive)

| arm | MINE Sharpe | VERIFY Sharpe | note |
|---|---|---|---|
| Coil-Floor in up-regime only (no E1) | 0.442 | 0.426 | MINE better than SYS in 48/50 |
| E1 only (no CF) | 0.212 | 0.671 | E1 is out of sample only in MINE: 0.21 vs placebo median 0.11 |
| no vol-target | 0.252 | 0.652 | Sharpe ≈ SYS (25/50, 20/50); maxDD −44 / −38 vs −36 / −27 |
| CF without the regime filter | 0.123 | 0.575 | SYS better in 33/50 and 39/50 |

**What each layer does:**
- The **CF regime filter** is the clearest helper.
- **Vol-target** cuts drawdown but not Sharpe.
- **E1 out of sample (2004-12)** is weak; its VERIFY strength is in-sample.

## Notes

- **Crises:** 2008 SYS −18 % vs SPY −38 % and BASE −50 %. 2022 SYS −10 % vs SPY −20 % and BASE −18 %.
- **Placebo:** in MINE, SYS lies inside the random-candidate p10-p90 range. In VERIFY it is above the p90.
- **Conclusion.** The three-layer account is a large improvement on the current Edge account, mostly through risk control, but it does not beat SPY.
- **Not tested.** An SPY core with a SYS satellite (the low 2008 / 2022 drawdowns suggest diversification) is a new hypothesis.
