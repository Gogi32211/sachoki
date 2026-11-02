# OPTIONS_FLOW_V1 — does option flow predict the stock? (sealed 2026-11-02)

User 2026-11-02, "ki, daiwye", on the 5-line plan sent after the OPTIONS_HIST_V1 download (500 underlyings, 80.5 M daily option bars, 2024-11..2026-11).

1. **Question.** Does option flow on day t predict the stock's A2 (Book21, entry at the next open)?
2. **Deciding first test.** STOP a hypothesis if its feature's MINE daily rank IC on the claimed side is < +0.01. H2 also STOPs if > 80 % of its events fall on the stock's own volume-spike days (≥ 2× avg_vol_20d).
3. **Hypotheses (k = 3, α = 0.05/3).**
   - H1: put/call spike PCR_z ≥ 2 = booster.
   - H2: call surge ≥ 3× its own 20-day norm = booster.
   - H3: steepest-decile put skew (XZZ) = veto.
4. **Controls.**
   - A2 is ATR-matched excess.
   - Base = the same option universe and days without the event.
   - Earnings windows are excluded (descriptive only).
   - Spot comes from put-call parity, because frame prices are split-adjusted and strikes are not.
   - H2 is also measured inside stock-volume days.
5. **Bar.** Two years cannot meet the 12/18-year rule, so the best label is FORWARD_CANDIDATE: Δ ≥ +0.5 on the claimed side, block bound beyond 0, MINE and VERIFY agreeing, ≥ 100 days, ≥ 50 tickers, ≥ 60 % of months. A FORWARD_CANDIDATE gets a forward seal, never a build.

**Assumptions.** r = 4.3 % flat, no dividends in BS, American options treated as European (near-ATM, 20-60 DTE: small error). IV and skew are measured on the last trade of the day, which can be stale.
