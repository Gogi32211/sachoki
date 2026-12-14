# EMA200_RETEST_V1 — H1 NULL (STOP), H2 WEAK: a fresh EMA200 touch is an ordinary uptrend day; a rising EMA200 is better than a flat one only in some eras

Seal `5f4d545257d42f63` (k = 2, α 0.025). V2F = fresh touch of EMA200 (no touch in the previous 10 bars) in an intact uptrend: EMA50 ≥ 1 ATR over EMA200, EMA20 > EMA200,
low ≤ EMA200 + 0.5 ATR, close ≥ EMA200 − 1 ATR. UP = EMA200 +1 % or more over 20 bars. Book21 market excess, entry next open, Book exit.

| | 2004-12 | 2013-21 | 2022-26 (descr.) | pooled 2004-21 | verdict |
|---|---|---|---|---|---|
| H1 V2F ∧ UP vs rising-EMA200 uptrend not at EMA200 (same day cell) | +0.04 (CI −0.26 … +0.34) | not read | not read | — | **NULL (STOP)** |
| H2 V2F ∧ UP vs V2F with EMA200 flat / falling (same year cell) | **+1.55** (CI +1.12 … +1.97) | **−0.23** (CI −0.56 … +0.09) | +2.20 | +0.56, block bound +0.006, 14/18 yrs | **WEAK** (VERIFY < 0) |

- H1: touching EMA200 is worth nothing over any other day of a rising-EMA200 uptrend (raw 60 d: +1.93 % vs +1.87 %; up 54.7 % vs 54.8 %).
- H2: the slope separates in 2004-12 (+0.55 in 2004-07, +2.42 in 2008-12) and 2022-26, not in 2013-17 (−0.37) or 2018-21 (≈ 0). Above the placebo (p 0.005; p95 +0.12),
  without top-20 tickers +0.45, trimmed +0.46. Raw: touches with a flat / falling EMA200 average +1.02 % in 60 d vs +1.93 % with a rising one — the useful content is
  "avoid an EMA200 touch when EMA200 has stopped rising", i.e. a veto, era-dependent.
- RS21 and EMA50 slope inside V2F ∧ UP: −0.40 / −0.80 (CIs wide, descriptive).
- Pre-seal review fixed five points before sealing (fresh-touch definition, H1 control slope, EMA200 warm-up, NaN STOP, DRY path).

Nothing in the Brain changes. Candidate (user's decision): a forward read of the H2 veto "EMA200 touch with EMA200 flat / falling".
