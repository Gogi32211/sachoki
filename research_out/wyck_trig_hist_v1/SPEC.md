# WYCK_TRIG_HIST_V1 — tLPS / tEVR on 2004-21 (sealed 2026-11-09, Protocol v3, k = 2)

Seen only on 2021-26 (tLPS +0.53, tEVR +0.49 market-excess). Rebuilt from OHLCV with the production function
(`wyckoff_trig_engine.compute_wyckoff_trig`) on the Book21 stitched frame; contract passed before sealing (parity vs prod
accuracy ≥ 0.989, Jaccard ≥ 0.938; truncation lookahead 0/200).

- **H1 tLPS, H2 tEVR**: every fire bar, Book60, M = raw − same-day market mean. α = 0.025 each.
- **First test**: MINE (2004-12) M < +0.10 → STOP.
- **SUPPORTED** = 2004-21 pooled M ≥ +0.19, block bound > 0, ≥ 200 days, ≥ 100 tickers, MINE > 0, VERIFY > 0, **and** the trigger beats
  same-day valid-range bars without a trigger by ≥ +0.10 in MINE and VERIFY. Without the last → RANGE_NOT_TRIGGER. WEAK = v3 weak.
- 2022-26 descriptive only. Nothing changes live; SUPPORTED → a forward seal for the user.
