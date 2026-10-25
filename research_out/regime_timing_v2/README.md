# REGIME_TIMING_V2 (seal 386938d10a3953ce) — I1 FAIL on the independent 2017-2021 history

Data: Massive grouped daily 2016-10-27..2021-12-31 (Developer plan, one month), CS + ADRC incl. delisted, 8,286 tickers,
6.44 M bars (research_out/hist_1d_v1/build.py → QUANT_RESEARCH SSD). **Data contract vs studio_analytics.duckdb on
2021-07..12 (420,920 rows, 3,451 tickers): close median |diff| 0.00 % (p95 0.01 %), RSI 0.1 (p95 4.7), ATR 0.09 % → PASS.**

Window OLD 2017-04-03..2021-09-30. F = Book.adj(RSI<35) − Book.adj(RSI≥65).

| | value |
|---|---|
| F mean OLD | **−0.75** (strength beat oversold) — cf. MINE 2021-10..2023 +0.87, VERIFY 2024-26 −1.52 |
| RSI-zone main effect OLD | <35 +0.02 · 35-50 −0.22 · 50-65 −0.02 · ≥65 −0.02 |
| **I1 SPY<EMA200** | T +0.67 [lb95 −0.11]; DIP days 74 in 4 episodes; F in DIP **−0.53** vs MOM −0.76 → separation +0.23 → **FAIL** |
| I1 by year | 2017 +1.38 · 2018 +0.78 · 2019 −0.70 · 2020 +2.03 · 2021 +0.32 |
| I2 VIXY>SMA50 (descriptive) | T +0.66 [lb +0.15]; F in DIP −0.21 vs MOM −0.88 (fear narrows the gap, dips still lose) |
| I3 factor momentum (descriptive) | T +0.21 [−0.57]; separation −0.10 |

Reading:
- Over ten years the oversold-vs-strength spread is NEGATIVE in 2017-21 and 2024-26 and positive only in 2021-10..2023
  (the 2022 bear and its recovery). "Bear market → buy dips" does not hold: in the 2018-Q4 / 2020 DIP days, dip-buying
  still did not beat strength (−0.53). 2022 was the exception, not a rule.
- Consequence for the book: MINE (2021-10..2023) — where every Edge setup was mined — is the ONE stretch where raw
  oversold-buying paid. Setups that survived VERIFY (2024-26) paid against the tide; the 2017-21 history is now the
  natural, independent place to re-test the whole book (needs T/Z/L codes on the hist frame — not built).
Nothing changes in the Brain.
