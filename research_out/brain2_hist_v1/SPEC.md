# BRAIN2_HIST_V1 — would a Brain that learns from the Analytics Center beat Brain1? (sealed 2026-12-05)

**User:** "momismine da brain2 rom gavaketot damatebit? sadac analiticsidanac aiRebs xolme codnas?" → plan (test history before building) → "ki, daiwye".

**Question.** On the same 2004-21 hist fires, with the same vetoes and the same 10-slot execution, does the Brain2 rule beat the Brain1 rule?

| arm | which setups | order within a day |
|---|---|---|
| **B1 (Brain1)** | today's registry live setups (41) | tier → registry median → ev_n |
| **B2 (Brain2)** | any setup whose Analytics belief at the last month-end before the fire has 20-y factor-free long-run > 0, class *static*, ≥ 100 settled days | F6 ensemble forecast z = μ/σ (regime + factor + context forecasters, walk-forward) → ev_n |

Beliefs and forecasts are point-in-time (monthly snapshots from 2008-01-31; contract: settled-only 360/360, F6 coverage 100 %).

**Tests (k = 2, α = 0.025 one-sided), VERIFY 2013-01..2021-09 decides; MINE 2008-02..2012-12 descriptive.**
- **H1 (first test)** — fire level: each B2 ticker-day's market-excess Book return (M2) minus the same-day mean of B1's ticker-days. SUPPORTED = mean ≥ +0.19 pp and block bound > 0, ≥ 200 days, ≥ 100 tickers. **VERIFY mean < +0.19 → STOP, Brain2 not built.**
- **H2** — account: Sharpe(B2) > Sharpe(B1) and > Sharpe(VOLTGT_SPY = SPY at min(1, 16 %/vol20)), and the block-bootstrap lower bound of the daily return difference B2 − B1 > 0.

**Build** only if H1 SUPPORTED and H2 PASS — then as a paper book beside FULL / STRICT with its own forward seal. Nothing in the live Brain changes without the user's ✅.

**Honesty.** CORE_ACCOUNT_HIST_V1, RANK_POOL_V1 and REGIME_ANALOG_V1 already failed nearby ideas. F6 is today's champion chosen on 2017-26 (overlaps VERIFY), so a Kalman-ordered B2 is reported beside it. Arm sizes were counted before sealing (no outcome read).
