# CCI_COIL_V1 — sealed 2026-11-15 (k = 2, α = 0.025 one-sided)

**User idea.** Take the RSI coil-retest logic (〰 RSI-C) and apply it to CCI(20): CCI crosses 0 downward and then reclaims 0, with the corresponding values.

**Thresholds** (equal percentile, RSI → CCI): 35 → −135, 50 → 0, 55 → +55, 70 → +170.

**CCI signal.** CCI reclaims 0 (CCI[t] > 0 ≥ CCI[t−1]). Over the previous 20 bars all CCI values sit in −135..+170, with a push ≥ +55 that is later followed by CCI < 0. Entry is the next open.

**Tests.**
- **H1.** The CCI signal on its own: Book60 M > 0.
- **H2.** RSI_COIL_RETEST_V1 signals that also have a CCI signal on t−3..t, minus RSI signals without one (Δ > 0).

**First test.**
- H1 stops if MINE < +0.10.
- H2 stops if ≥ 80 % of RSI signals already have the CCI signal (redundant), or if the MINE Δ < +0.10.

**Bar.** Protocol v3. M or Δ ≥ +0.19, block bound > 0, positive in MINE and in VERIFY, ≥ 12/18 years, ≥ 200 days and ≥ 100 tickers. WEAK is ≥ +0.095 with a positive iid-day bound.

**Seen before.**
- RSICCI_CROSS_V1, the joint RSI>50 & CCI>0 cross: NULL.
- RSI coil signal: WEAK +0.14.
- RSI and CCI correlate at 0.85.

**Descriptive.**
- Plateau variants.
- conf window 1 and 5 bars.
- RSI ∧ CCI × the 1H / 4H washout cells.
- Bands, years, top-20 removed, HOLDOUT, and the user examples.
