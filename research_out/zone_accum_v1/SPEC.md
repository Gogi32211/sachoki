# ZONE_ACCUM_V1 — accumulation inside a zone and zone type (sealed 2026-11-22)

Events: zone-v2 UP exits, full Book21, Book60 market-excess (next-open entry). k = 5, α = 0.01. VERIFY 2013-21 decides.

| H | What | Side |
|---|---|---|
| H1 | TURN = Σ zone volume / shares outstanding (SEC XBRL, split-adjusted, filed before the exit) Q5 − Q1 | + |
| H2 | RELVOL = zone mean volume / 60-bar pre-zone mean, Q5 − Q1 | + |
| H3 | NETACC = close-location-weighted volume share, Q5 − Q1 | + |
| H4 | ACC (below EMA200, ≥ 40 % off the 250-bar high, high ≥ 60 bars ago) − REACC (above EMA200, +20 % in 120 bars, ≤ 25 % off high) | two-sided |
| H5 | TURN Q5 − Q1 inside ACC minus inside REACC | two-sided |

Cells year × band × ATR q × $vol q × zone-length tercile. First test |D| < 0.19 → STOP. Data contract for shares (split agreement ≥ 90 %,
TURN coverage ≥ 80 % VERIFY) else H1/H5 NULL. SUPPORTED: |D| ≥ 0.5, block bound, median, drop-top3, ≥ 6/9 yrs, monotone (H1-H3). Full spec: `spec.json`.
