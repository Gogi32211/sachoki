# VOL_SIZE_V1 — sealed 2026-11-12 (k = 2)

Per-position inverse-volatility sizing on the REGIME_EXPO_V1 account engine (10 slots, hist Edge stream, Book exit, 50 paired runs).
- size = booked/10 × clip(day median σ̂ / σ̂, 0.5, 2), gross ≤ 100 %. **H1** σ̂ = HAR on the Parkinson range (fit 2004-08, frozen);
  **H2** σ̂ = ATR14 (the one-line Brain version). BASE = equal weight (book_equal).
- First tests: HAR QLIKE ≤ 0.95 × ATR on 2009-12 (else H1 STOP); MINE median ΔSharpe < +0.05 → STOP.
- BETTER: both windows ΔSharpe ≥ +0.10, ≥ 40/50 runs better, maxDD not worse, above the same-day-permutation placebo p90.
- Prior: old risk-based sizing cost ~2 pp/yr; account vol-target = insurance. 2022-26 prod run descriptive.
