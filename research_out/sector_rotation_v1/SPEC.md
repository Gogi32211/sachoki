# SECTOR_ROTATION_V1 — pre-registered 2026-12-03

**Question (the user's strategy).** Every month-end, pick the leading sector(s) by 3-month momentum and hold their 5 leading stocks, the best 6-month return among liquid names. When leadership moves to another sector, rotate into that sector's top 5. Does this beat SPY (2004-26)?

- **Main variant (fixed now):** 2 sectors × 5 stocks, equal weight, monthly. Decide at the month-end close, trade at the next open. Cost: 10 bp per side.
- **Liquid set:** the day's top 1000 by dollar volume, price ≥ $5. Delisted names are included.
- **Descriptive grid:** 1 / 2 / 3 sectors × 3- or 6-month sector strength. It is reported, never used to pick.
- **Benchmarks:**
  - SPY buy-and-hold, price and price + 1.8 %/yr dividends;
  - SECTOR_IDX: the same sectors held as all their liquid names — sector timing without stock picking;
  - EW_ALL: all liquid names.
- **Verdict:** BETTER if CAGR **and** Sharpe beat SPY (+div) in both 2004-12 and 2013-21; MIXED if in one; WORSE if in neither. 2022-26 is reported.
- **Checks first:** sector-map coverage by year; constructed sector indices vs XL* ETFs (correlation).
