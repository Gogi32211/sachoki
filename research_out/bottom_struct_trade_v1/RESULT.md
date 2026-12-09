# BOTTOM_STRUCT_TRADE_V1 — RESULT (seal 4e23711e9fbfdca7)

**0/3 NULL. Measured with its own trade, the first-HL1-after-a-deep-low setup is a random trade with the same geometry.**
Stop under the low, target at the swing high (or low + 4 ATR), 120 bars, costs 0.15 % per side: the setup earns −0.02 / +0.08 / +0.01 R
per trade and a same-day placebo with the same ATR distances earns −0.06 / +0.07 / +0.02 R. The in-sample conditioners point the
expected way but are small and not significant. Book60 was not the reason ORDERLY_RECOVERY_V1 failed.

| test | side | MINE 2004-12 | VERIFY 2013-21 | HOLDOUT 2022-26 | block bound MINE / VERIFY | verdict |
|---|---|---|---|---|---|---|
| A: setup R − placebo R | + | +0.039 | +0.009 | −0.006 | −0.010 / −0.028 | NULL (11/18 yrs) |
| H1: orderly recovery (K0 + M1), u-matched | + | +0.077 | +0.031 | +0.069 | −0.042 / −0.080 | NULL |
| H2: RSI lowest quintile on the HL1 bar, u-matched | − | −0.180 | −0.048 | −0.050 | −0.017 / +0.107 | NULL (VERIFY short of −0.10) |

| setup trades | n / days | R mean / median | % mean / median | target / stop / time-out | win R / loss R | bars held | placebo R |
|---|---|---|---|---|---|---|---|
| MINE | 17,764 / 1,639 | −0.018 / −0.006 | −0.46 / −0.10 | 47.4 / 48.2 / 4.4 % | +0.98 / −1.07 | 24.7 | −0.058 |
| VERIFY | 19,203 / 1,893 | +0.075 / +0.077 | +2.00 / +1.16 | 49.3 / 43.1 / 7.6 % | +1.03 / −1.09 | 28.3 | +0.066 |
| HOLDOUT | 16,595 / 1,070 | +0.014 / +0.023 | −0.04 / +0.33 | 50.0 / 47.3 / 2.6 % | +1.01 / −1.07 | 20.1 | +0.019 |

Notes:
- 65,928 events, 55,770 traded (10,158 skipped: the next open was already beyond the stop or the target); 278,845 placebo trades.
- A by band (MINE + VERIFY): < 21 +0.015 · 21-89 +0.037 · ≥ 89 −0.011 R; liquid-500 +0.051; eras 2004-07 +0.003 · 2008-12 +0.067 ·
  2013-17 +0.007 · 2018-21 +0.008 · 2022-26 −0.006.
- H2 is on the claimed side in every window and band (−0.09 / −0.14 / −0.14 R by band) but only MINE clears its bar; with the features
  picked in-sample it stays a description: an HL1 whose RSI is still in its lowest fifth is the weaker trade.
- Raw close returns from the entry (20 / 60 / 120 bars): MINE −0.6 / −1.9 / +1.9 %, VERIFY +1.4 / +3.1 / +3.6 %, HOLDOUT +0.2 / −0.4 / −0.2 %.

No live change.
