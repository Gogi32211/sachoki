# RSI_FLAT_DIV_V1 — sealed 2026-11-12 (k = 3, α = 0.0167 one-sided)

**User pattern** (AMD 2026-02/04). Price is flat over a 40-bar base while RSI slowly rises.

**Definition.** Over 40 bars:
- the fitted price change is within ±5 % and the range is ≤ 30 %;
- the fitted RSI rise is ≥ +12 points, and RSI ends above 50 (DIV);
- the event is the first bar of DIV; entry is the next open.

AMD is caught on 2026-04-01 (the user's line is on 04-07).

**Tests.**
- H1 DIV: M > 0.
- H2 DIV − NORSI (same flat base, RSI flat or falling).
- H3 DIV − BELOW (RSI rose but ended ≤ 50 = the mechanical drift toward 50).

**First test.** MINE < +0.10 → STOP.

**Bar.** Protocol v3, as in RSI_COIL_RETEST_V1.

**Power.** MDE: H1 0.16, H2 0.20, H3 0.27.

**Seen before.** Pivot divergence RSI_CCI_DIV_V1 0/6, RSI-50 cross coin-flip, RSI_COIL_RETEST_V1 WEAK.
