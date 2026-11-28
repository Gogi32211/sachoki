# VOLTGT_SPY_V1 — 1/2: H1 NULL (Sharpe, bound just misses) · H2 SUPPORTED (drawdown)

**Seal:** e49fe7a5f507aa90

**Rule.** SPY at min(1, 16 % / 20-day vol); cash earns 0 %.

| window | managed Sharpe / CAGR / maxDD | SPY total return Sharpe / CAGR / maxDD | constant same-average exposure maxDD | avg weight |
|---|---|---|---|---|
| MINE 2004-12 | **0.468** / 5.6 % / **−36.1 %** | 0.327 / 4.8 % / −55.2 % | −50.2 % | 0.88 |
| VERIFY 2013-21 | **1.159** / 14.6 % / **−17.0 %** | 1.012 / 16.5 % / −33.7 % | −31.9 % | 0.94 |
| HOLDOUT 2022-26 | 0.678 / 9.0 % / −19.8 % | 0.642 / 10.2 % / −24.5 % | −22.4 % | 0.91 |

## Verdicts

- **H1 NULL.** The Sharpe gain is +0.14 / +0.15 in both windows. The 2.5 % block-bootstrap bound of the 2004-21 difference is −0.022, just below 0.
- **H2 SUPPORTED.** The drawdown is 14.1 / 14.9 pp smaller than the same average exposure without timing.

## Calendar years

| year | managed | SPY total return |
|---|---|---|
| 2008 | −22 % | −37 % |
| 2020 | +12 % | +18 % |
| 2022 | −16 % | −18 % |

## Variants: a plateau, not a peak

| variant | MINE / VERIFY / HOLDOUT Sharpe | note |
|---|---|---|
| 12 % target | 0.48 / 1.15 / 0.71 | maxDD −29 / −14 % |
| 20 % target | 0.46 / 1.15 / 0.67 | |
| 60-day vol | 0.46 / 1.07 / 0.64 | |
| monthly rebalance | 0.51 / 1.06 / 0.68 | |
| SPY < EMA200 → 50 % | 0.36 / 1.10 / 0.65 | weaker |

## Read

- Volatility management on SPY is the one rule that improves on SPY consistently. Its drawdown benefit is robust (14 pp in both windows); its Sharpe benefit is consistent but just short of the bound.
- It costs return in calm bull years. VERIFY CAGR is 14.6 vs 16.5 with cash at 0 %; T-bill income on the ~6-12 % cash would narrow that.
- From now on this managed SPY is the benchmark for any account.
