# FURIE_EMA_X_V1 — 0/6 STOP (seal 9b775938c0d2467b)

The FURIE curve END (point-in-time, does not repaint) crossing an EMA adds nothing over the plain close × EMA cross.

| arm | OVERLAP with price cross | MINE A2 | VERIFY A2 | MINE+VERIFY A2 | MINE PC | VERIFY PC | years | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 FURIE32 ↑ EMA20 (+) | 0.86 | −0.09 | −0.12 | −0.11 | −0.08 | +0.05 | 6/18 | STOP |
| H2 FURIE32 ↓ EMA20 (−) | 0.86 | +0.02 | +0.05 | +0.03 | +0.09 | +0.11 | 7/18 | STOP |
| H3 FURIE64 ↑ EMA50 (+) | 0.85 | −0.08 | −0.17 | −0.13 | −0.03 | +0.06 | 6/18 | STOP |
| H4 FURIE64 ↓ EMA50 (−) | 0.85 | +0.01 | +0.10 | +0.06 | +0.11 | +0.16 | 7/18 | STOP |
| H5 FURIE128 ↑ EMA200 (+) | 0.73 | −0.20 | −0.31 | −0.26 | +0.16 | +0.15 | 4/17 | STOP |
| H6 FURIE128 ↓ EMA200 (−) | 0.75 | +0.02 | +0.10 | +0.07 | +0.28 | −0.13 | 7/17 | STOP |

PC = A2 − same-date mean A2 of plain close × same-EMA crosses in the same direction. 20-bar cooldown, 75k-288k events, 4-9k tickers.

- 32/64: > 80 % of FURIE crosses come with a price cross of the same EMA within 5 bars — the same event, a few bars later or earlier.
- Every up-cross is on the WRONG side (A2 −0.09 .. −0.26), every down-cross slightly positive (+0.03 .. +0.07) = the fade-strength law
  again (plain price × EMA200 up −0.36 / −0.36 MINE / VERIFY; FURIE32 × FURIE128 up −0.03 / −0.07, down +0.04 / +0.08).
- H5: FURIE128 ↑ EMA200 is less bad than price ↑ EMA200 (PC +0.16 / +0.15) but still −0.26 in absolute terms — a smoother lags,
  so it crosses after the price has already done its chase. Not a booster.
- HOLDOUT 2022-26 descriptive: all within ±0.13.
