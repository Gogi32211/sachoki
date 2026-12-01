# TZ_ARROWS_FWD_V1 — sealed 2026-12-02 (Protocol v3, FORWARD-ONLY)

↑ / ↓ arrows on 15 TZ codes (rules.json + arrows.py, frozen; the app's backend/tz_arrows.py is an identical copy).
- **H1 ↑ (booster):** ↑ bars vs same-day coded bars without an arrow, h20 market-excess > 0.
- **H2 ↓ (veto):** ↓ bars vs the same control < 0. k = 2, α = 0.05/2. Full eligible universe primary; liquid-500 descriptive.
- **Read 2027-12-31** (both). CONFIRMED |Δ| ≥ 0.19 + block bound; WEAK ≥ 0.095 + day bound; < 100 days / tickers → UNDERPOWERED,
  re-read once 2028-12-29. `test.py <seal> --dry <from> <to>` = pipeline check only.
