# Z6_1H_FWD_V1 — sealed 2026-12-02

**Question.** After the seal, do 1H Z6 bars with the frozen ↑ arrow beat the same day's 1H Z6 bars without an arrow over the next 20 1H bars? Universe: the previous day's liquid-500.

- **Rule frozen:** `rules_frozen.json`. It has 3 up families: Wyckoff E RD#2 on the previous day; bar_line5 VR-PS-R2L on the previous day; 🎬✗ in the previous 6 days. ↑ needs 2 of the 3.
- **Pipeline:** `build_frozen.py`, a frozen copy of `tz_arrows_intra/build_intra.py`.
- **Seen, not evidence:** 2013-21 +0.20 (median +0.12) · 2022-26 +0.30 (median +0.03), 12/14 years. Z6 ↑ is the only side that PASSED on two TFs (1D and 1H).
- **Read:** verdict 2029-12-31, once; interim 2027-12-31 is descriptive. The script refuses earlier.
- **Bar:**
  - CONFIRMED = Δ ≥ +0.19 AND block bound > 0 AND ≥ 200 days AND ≥ 100 tickers;
  - WEAK = Δ ≥ +0.095 AND day bound > 0;
  - else NULL;
  - too few days or tickers → UNDERPOWERED.
