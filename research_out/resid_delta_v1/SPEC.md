# RESID_DELTA_V1 — sealed spec (Protocol v3, k = 2, α 0.025)

**Question.** Does residual volume delta — the 1m-polarity delta (TradingView intrabar method) not explained by the day's own candle — predict money?
- **H1 (+)** hidden accumulation: 20-row cumulative residual z (cr20) first crosses ≥ +2. Control: cr20 < +2. Arms 15,465 / controls 2,472,942.
- **H2 (−, veto)** hidden distribution: close within 5 % of the 60-row high and cr20 first crosses ≤ −2. Control: near high and cr20 > −2. Arms 7,289 / controls 968,869.

**Data.** Massive 1m, regular session; per bar c>o buy / c<o sell / equal → vs previous close / equal → previous status. Residual = daily delta share − OLS fit on the previous 250 days (move/ATR, close location, body/ATR). Liquid-500 EVAL rows (2,599,636 rows, 2700 syms, 2004-10-26..2026-10-02).

**Measurement.** Book21 market excess, entry next open; cell = day × price band × r60 tercile; ≥ 2 control rows.

**Windows.** MINE 2005-01-03..2012-12-31 · VERIFY 2013-01-02..2021-12-31 · HOLDOUT 2022-01-03..2026-10-02 (descriptive; H2 idea came from a 2026 NVDA chart).

**First test** (each H on its own): MINE claimed-side x < +0.19 → STOP.
**Bar.** SUPPORTED = VERIFY ≥ +0.19 claimed side, MINE > 0, block bound > 0, beyond placebo p95 (200). WEAK = ≥ +0.10 and day bound > 0. Else NULL.

**Descriptive.** Same rules on raw 1m delta and on our candle delta; years; bands; median; plain 5/20/60 %; 10-bar ±1 ATR.

**Data contract.** PASS with warnings: 0 duplicate (sym,d); thin 2003 = warm-up; 0.08 % price steps > 35 % (series boundaries / real moves; fit is within one series; Book21 bad-print guard on M).

**Known weakness.** 2004 has little residual (250-day warm-up from 2003-09) so MINE starts 2005. A series and B series of the same sym are concatenated at 2022 (1m fetched split-adjusted in Oct 2026, same basis). Rows of a cr20 episode overlap the 60-bar horizon; first-cross rule + block bootstrap. Prior: our candle delta had no edge (D+delta −0.43, 'delta leads price' failed); no sealed delta study in LEDGER. The residual model's R² falls 0.42 → 0.21 over the years (polarity less explained by candles).

**Review.** independent review 2026-12-16: no blocker (lookahead, alignment — close vs Book21 median ratio 1.0000, nearhi 99.74 % agree, r60 ρ 0.997 — side handling clean). Applied: first rule needs 10 known prior rows; l500_daily.parquet hashed; row-count window stated; HOLDOUT is reported descriptively by protocol v3; B-only syms start ~1 y into 2022+ (fit warm-up) — HOLDOUT arm counts by year in by_year.
