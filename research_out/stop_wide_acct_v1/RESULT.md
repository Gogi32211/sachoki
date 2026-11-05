# STOP_WIDE_ACCT_V1 — F20 NO_CLEAR_DIFFERENCE · F25 NO_CLEAR_DIFFERENCE (seal c4b83e2db194f47d, run 2026-11-05)

book_equal account (10 equal slots, one per ticker, sector ≤ 40 %, random daily order, no gates / regime multipliers),
2,203,508 hist candidates 2004-21 + 628,200 prod 2022-26; 50 paired runs per exit.

| | Sharpe better (of 50) | median Sharpe V / BOOK | Δ maxDD median | Δ CAGR median |
|---|---|---|---|---|
| F20 MINE 2004-12 | 25 | 0.05 / 0.10 | −0.35 pp | −0.39 |
| F20 VERIFY 2013-21 | **47** | 0.40 / 0.23 | +1.71 | +3.31 |
| F20 2022-26 (prod) | 25 | 0.14 / 0.13 | +2.95 | +0.09 |
| F25 MINE | 28 | 0.06 / 0.10 | −0.32 | +0.17 |
| F25 VERIFY | 37 | 0.38 / 0.23 | +1.71 | +3.00 |
| F25 2022-26 (prod) | 30 | 0.20 / 0.13 | +2.41 | +0.86 |

Crises (median return / maxDD): GFC 2007-10..2009-06 BOOK −47.1 / −65.4 · F20 −55.2 / −67.3 · F25 −51.7 / −67.6;
2008 ≈ equal (−50); COVID Feb-Apr 2020 BOOK −28.3 · F20 −24.7 · F25 −26.2; 2022 BOOK −19.1 · F20 −17.8 · F25 −16.3.

Reading: the wider stop wins clearly only in 2013-21 (a bull era with V-shaped dips); 2004-12 is a coin flip and the GFC is
worse; 2022-26 is a coin flip. Not BETTER by the sealed bar → the −15 % Book stop stays.

Caveat (the bigger finding): the account itself is weak under every stop — maxDD −68 % (2004-12) / −50 % (2013-21),
CAGR ≈ −0.6 / +2.6 % with BOOK. This sim has no gates and no regime multipliers (the live book has them), but it repeats
the known result (20-year retest book_equal +2.4 %/yr, DD −58 %): the account's risk is selection and market exposure
(10 random fires among hundreds, 2008 −51 %), not the stop width.
