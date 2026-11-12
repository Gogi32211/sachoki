# RESERVE_MASS_V1 — sealed spec (2026-11-12)

**Question.** The 10-slot Edge account is almost always full (9.92 of 10 slots), so on mass-fire days — where the edge sits
(BRAIN_ACCOUNT_WATERFALL_V1: +3.5 % Book exit vs +0.6 % on other days) — it buys almost nothing. Does a 3-slot reserve, held in
SPY and opened only on the day after a mass-fire day, give a better account?

**Mass day.** Candidate count on signal day t ≥ 90th percentile of the previous 250 days (≥ 120 days of history); known at the close of t.

**Arms** (REGIME_EXPO_V1 engine: 10 equal slots, sector ≤ 40 %, Book exit, 15 bp/side, 50 paired runs = 10 seeds × 5 offsets)
- BASE — cap 10 every day, idle cash earns 0.
- RM — cap 7; cap 10 on the entry day after a mass day; no forced trims; idle cash in SPY (rebalanced at the open, |Δ| > 1 %, 5 bp/side).
- BLEND — cap 10 with slots of (1 − w̄)/10, idle cash in SPY; w̄ = RM's median mean SPY weight → same market exposure, no timing.

**Tests (k = 2, α = 0.025)**
- H1 timing: RM vs RM with random release days (same count per year; 10 draws × 10 seeds). BETTER = MINE and VERIFY: offset-0 ΔSharpe(RM − BASE) above placebo p90 and ≥ +0.10 above the placebo median. First test: MINE excess over placebo median < +0.05 → STOP.
- H2 account: RM vs BLEND, paired. BETTER = MINE and VERIFY: median ΔSharpe ≥ +0.10, better in ≥ 40/50, maxDD not worse. First test: MINE median ΔSharpe < +0.05 → STOP.

**Honesty.** MASSDAY_V1 WATCH (26 episodes); nothing ranks inside the daily pool (the reserve takes random mass-day fires); the SPY sleeve
adds beta, which BLEND removes. MDE ≈ +0.07 Sharpe. HOLDOUT 2022-26 (prod EDGEP fires) descriptive only.
