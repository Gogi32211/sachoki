# RSI_COIL_RETEST_V1 — sealed 2026-11-12 (k = 3, α = 0.0167 one-sided)

**User pattern** (COKE 2025-09/10, AMD 2026-03/04). RSI stays inside a 35-70 coil for 20 bars. It makes a first push (≥ 55), comes back below 50 (the retest), and then reclaims 50 again. That reclaim is the signal; entry is the next open.

**Definition change before the seal.** The planned v1 (35-65 coil, retest holding 45-52) caught neither example. v2 catches COKE 2025-09-30 and AMD 2026-04-01. No outcome was looked at.

**Tests.**
- H1 signal: M > 0.
- H2 signal − plain (a 50-reclaim in the coil without the push-and-retest).
- H3 signal − nocoil_pp (the push-and-retest reclaim, but RSI left 35-70).

**First test.** MINE < +0.10 → STOP.

**Bar.** Protocol v3 (Book60 M ≥ +0.19, block bound > 0, both windows > 0, ≥ 200 days / 100 tickers); difference test for H2 and H3.

**Power.** MDE: H1 0.10, H2 0.26, H3 0.15.

**Seen before.** The RSI-50 cross is a coin-flip; RSI55_RECOVERY_V1 is NULL. The pattern is common (~43 % of 50-reclaims).

**Descriptive.** Plateau variants (hi65, lo30, lo40, N 15/30, push 60), bands, eras, top-20 removed, Fama-MacBeth, h5/h10/h20, HOLDOUT and the two examples.
