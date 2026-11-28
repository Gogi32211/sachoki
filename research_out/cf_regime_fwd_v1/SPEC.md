# CF_REGIME_FWD_V1 — forward seal 2026-11-28

**Question.** Do 🧊Coil-Floor fires in an SPY up-regime (close > EMA200) beat the same-day market by more than fires in a down-regime? The measure is h20, entry next open.

**Origin.** COILFLOOR_AGE_V1 H2 SUPPORTED: +0.78 on the untouched universe.

**Windows.**
- Fires from 2026-12-01 to 2028-11-30.
- Interim look on or after 2028-01-03: numbers only, no verdict.
- Final read once, on or after 2029-01-02.

**Rule.**
- Fewer than 40 down-regime fire days → **INCONCLUSIVE**.
- **CONFIRMED** needs all of: diff ≥ +0.19, a 5 % block bound > 0, and up-regime M > 0.
- **WEAK** if diff > 0 without the bound.
- **NULL** otherwise.

**Power.** About 2 pp is detectable per 2 years, so NULL or INCONCLUSIVE is the likely outcome. The dry-run numbers are in spec.json.
