# SELL_BULL_FWD_V1 — sealed 2026-12-01 (Protocol v3, FORWARD-ONLY)

RITA SELL / BULL were mined on 2004-26 (all eras seen) → only data after the seal can test them.

- **Events:** P89 (open < EMA89 < close) or EMA200 cross-up. Rules frozen in `frozen_rules.py` (= backend/rita.py blob 7432d3a1).
- **H1 SELL (veto, −):** SELL events vs same-day events without SELL, h20 market-excess.  **H2 BULL (booster, +):** BULL vs same-day
  events without BULL. k = 2, α = 0.05/2. Full eligible universe primary; liquid-500 descriptive.
- **Reads:** H1 on 2027-12-31, H2 on 2028-12-29 (events from 2026-12-02 with matured 20-day outcome).
- **Bar:** CONFIRMED |Δ| ≥ 0.19 + block bound beyond 0 + ≥ 100 days + ≥ 100 tickers; WEAK |Δ| ≥ 0.095 + day bound; else NULL;
  fewer than 100 days / tickers → UNDERPOWERED (read again one year later, once).
- `test.py --dry <from> <to>` checks the pipeline on a past window; never the read.
