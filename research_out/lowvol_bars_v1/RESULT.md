# LOWVOL_BARS_V1 — 0/6, all STOP on the first test (seal 629059a903e20c31)

Contract: 1D codes = the app's codes (100 % on 234 k app-coded rows); 1H codes = hist store (100 %).
Low volume = rvol ≤ 0.5. Control = the same code on normal volume (0.8-1.25), matched by year × ATR quintile × price band × code. Universe: liquid-500 (1H: the previous day's).

| H | family · TF · test | MINE | VERIFY | HOLDOUT | pooled | verdict |
|---|---|---|---|---|---|---|
| H1 | INSIDE · 1D · size (lift) | 0.93 | 0.91 | 0.90 | 0.92 (n 24.8 k) | STOP |
| H2 | INSIDE · 1D · direction (M20 / Δ vs ctrl) | −0.18 / −0.16 | +0.00 / +0.15 | −1.11 / −0.99 | −0.10 / −0.01 | STOP |
| H3 | INSIDE · 1H · size | 1.08 | 1.04 | 1.05 | 1.06 (n 320 k) | STOP |
| H4 | ODD · 1D · size | 0.93 | 0.91 | 0.90 | 0.92 (n 17.6 k) | STOP |
| H5 | ODD · 1D · direction | +0.08 / +0.13 | −0.27 / −0.09 | −0.55 / −0.72 | −0.09 / +0.02 | STOP |
| H6 | ODD · 1H · size | 1.05 | 1.02 | 1.03 | 1.04 (n 91 k) | STOP |

## Notes

**1D: a quiet bar is followed by a SMALLER move, not a breakout.**
- The 10-day range is 8 % smaller than after the same code on normal volume, and the effect is monotone in volume: rvol 0.3 → lift 0.86, 0.5 → 0.92, 0.7 → 0.95.
- Lift is below 1 in 22 of 23 years.
- Other codes behave the same (lift 0.92). This is plain volatility clustering; the code does not matter.

**1D direction: nothing.**
- Mean and median are ≈ 0 and the sign flips between eras.
- 2018-26 is negative: INSIDE −0.49 / −1.11, ODD −0.58 / −0.55, and other low-volume codes are negative too. Quiet names lagged recent markets; this is not a bar effect.
- The first breakout side within 10 bars is ≈ the control (INSIDE up 50.7 % vs 52.3 %). Low volume slightly weakens the code's usual follow-through: Z5 breaks up 64 % vs 72 % on normal volume, Z11 56 % vs 63 %.

**1H: slightly larger next 20-bar range relative to 1H ATR** (lift 1.04-1.08; INSIDE at rvol 0.3 1.12; T10 1.18).
- Other codes show the same (1.06), so it is generic.
- It is partly mechanical: a quiet stretch shrinks the ATR denominator.
- It is below the 1.10 first-test bar.

**Not tested.** The user's example was XAUUSD on 1m. Stocks on 1D / 1H say "quiet stays quiet". 1m and gold remain untested.
