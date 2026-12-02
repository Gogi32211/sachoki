# SECTOR_ROTATION_V1 — WORSE than SPY (pre-registered a3f797e5)

Main variant: each month-end the top-2 sectors by 3-month momentum, and in each the 5 liquid names with the best 6-month return (10 names, equal weight). Trade at the next open, 10 bp per side.

| account | 2004-12 CAGR / Sharpe / maxDD | 2013-21 | 2022-26 | 2008 | Covid | 2022 |
|---|---|---|---|---|---|---|
| **MAIN** (2 sectors × top-5 momentum) | -0.0 % / 0.15 / -64 % | +8.2 % / 0.40 / -59 % | -29.7 % / -0.43 / -89 % | -34.6 | -31.5 | -4.6 |
| same sectors, all their liquid names | +3.8 % / 0.28 / -56 % | +11.2 % / 0.65 / -32 % | -1.4 % / 0.04 / -34 % | -43.0 | -31.6 | -6.7 |
| all liquid names, equal weight | +3.1 % / 0.25 / -62 % | +9.5 % / 0.59 / -39 % | +2.8 % / 0.24 / -29 % | -43.8 | -39.4 | -22.9 |
| SPY (price + 1.8 % div) | +4.6 % / 0.32 / -55 % | +16.1 % / 0.99 / -34 % | +11.1 % / 0.69 / -24 % | -36.6 | -34.0 | -18.5 |
| SPY (price) | +2.8 % / 0.24 / -56 % | +14.0 % / 0.88 / -34 % | +9.2 % / 0.59 / -25 % | -37.7 | -34.1 | -19.9 |

Grid (descriptive, never used to pick), CAGR / Sharpe 2004-26: K1_L63 -14.4/-0.09 · K1_L126 -3.0/0.19 · K2_L63 -4.3/0.08 · K2_L126 +2.0/0.24 · K3_L63 -1.9/0.11 · K3_L126 +3.3/0.27

## Notes

**Why the main variant fails.** The 6-month momentum leaders inside a hot sector are the most stretched speculative names. Examples: QUBT, RGTI, QBTS, IONQ, LUNR (Jan 2025, −27…−37 % the next month); SBET −82 %, ASST −47 % (Jun 2025).
- They mean-revert; this is the book's 'fade strength' law.
- 2023-26 cost −24 to −43 % a year.
- Baskets were re-computed from raw prices and match the equity.

**Sector timing alone does not beat SPY either.** SECTOR_IDX: 2004-12 +3.8 % / 0.28 vs SPY +4.6 % / 0.32; 2013-21 +11.2 % / 0.65 vs +16.1 % / 0.99; 2022-26 −1.4 % vs +11.1 %.

**Equal-weight stock portfolios start ~3 %/yr behind SPY.** EW_ALL +5.6 % vs SPY price +8.6 %. Cap-weighted mega-caps dominated 2013-26, and the lake prices carry no dividends.

**Contract.** Sector-map coverage of the liquid set is 50.9 % in 2004 → 86.0 % in 2021 → 97.2 % in 2026 → coverage gap before 2021. Unmapped names are mostly delisted, which tilts the mapped set toward survivors, i.e. in the strategy's favour, and it still loses.
Constructed sector indices track their XL* ETFs: correlation 0.78-0.96.

**Most chosen top sector:** {'Healthcare': 60, 'Energy': 58, 'Technology': 34, 'Consumer Discretionary': 18, 'Financials': 18, 'Communication Services': 17, 'Real Estate': 16, 'Utilities': 16, 'Materials': 15, 'Consumer Staples': 13, 'Industrials': 10}.
