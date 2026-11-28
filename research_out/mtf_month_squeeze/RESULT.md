# MTF_MONTH_SQUEEZE_DESC — descriptive (not sealed, no verdict), 2026-11-28

User idea: before a big move the 1M candle (or the last two) is small and volume rises; catch the break with 1W / 2W.
Definitions in desc.py (rr < 0.8 = month range below 0.8 × its 12-month median; VOL+ = month volume > 12-month mean;
trigger = first 1W / 2W close above the small month's high within the next 2 months, or the next month's close).

Backward view (liquid-500 month ends 2004-21, BIG = +40 % max high within 63 bars):
- small month before BIG 22.0 % vs before no-BIG 28.1 %; P(BIG | small) 3.8 % vs 5.1 % otherwise → small months precede FEWER big moves.
- two small months 9.8 % vs 11.5 %; P 4.1 vs 4.9 %.
- volume rising 60.7 % vs 46.8 %; P(BIG) 6.1 vs 3.6 % → volume rises before big moves, but that is volatility clustering.

Triggers, liquid-500 2004-21, M20 (day-mean) · Book60 A2 · BIG % · years +:
| | W1 | W2 | M1 |
|---|---|---|---|
| wide month (control) | −0.42 (−0.67) · −0.17 · 4.1 · 5/18 | −0.39 (−0.56) · −0.14 · 4.3 · 4/18 | −0.23 (−0.49) · +0.09 · 4.6 · 5/18 |
| small month (SQ1) | −0.04 (+0.10) · −0.02 · 2.7 · 11/18 | +0.06 (+0.15) · +0.10 · 2.9 · 11/18 | −0.09 (−0.20) · −0.11 · 3.0 · 10/18 |
| two small months | −0.17 (+0.02) · −0.13 · 2.7 · 9/18 | 0.00 (−0.15) · +0.07 · 3.0 · 11/18 | −0.06 (−0.10) · +0.04 · 2.9 · 13/18 |
| small + volume up | +0.09 (−0.09) · −0.08 · 3.6 · 9/18 | +0.24 (+0.09) · −0.02 · 3.9 · 10/18 | −0.45 (−0.65) · −0.56 · 3.8 · 6/18 |
AMD: the W1 small-month trigger fired 51× since 2004, 12 reached +40 % (AMD's own base rate 27 %); 2026-04-10 → +111 %.
Reading: none of the variants beats the market; the only contrast is that breaking a WIDE month's high is worse (chasing) than
breaking a small month's high (≈ 0). 1W / 2W / 1M timing does not change it. 2W anchor = even ISO-week pairs (TV's may differ).
