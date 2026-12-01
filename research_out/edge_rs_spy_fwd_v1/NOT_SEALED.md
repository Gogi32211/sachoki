# EDGE_RS_SPY_FWD_V1 — NOT SEALED (2026-12-01, user chose "ar daluqo" after the dry run)

Idea (post-hoc, a_edge_v1 filter table): EDGE + RS fires pay more when SPY is below its EMA200.
Dry run on seen days 2022-01-03 … 2025-10-31 (DRY_2022-01-03_2025-10-31.json):
- DOWN (SPY < EMA200): 63,438 fires / 273 days, raw h20 +1.50 (55.5 % win, PF 1.46); UP: 116,856 / 685 days, +0.25 (49.3 %, PF 1.07).
- H1 raw DOWN − UP +1.01 (block-60 bound −0.79); **H2 market-excess −0.57** — EDGE+RS beats the market LESS when SPY is down.
→ The raw advantage is the market's own rebound after SPY < EMA200 (any stock rises), not an EDGE+RS property; a 2-year window may
contain few SPY↓ days (low power). Closed without a seal. Draft spec / arms.py / read.py kept for reference only.
