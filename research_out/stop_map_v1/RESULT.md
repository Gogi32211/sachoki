# STOP_MAP_V1 — H1 WEAK · H2 STOP (seal 95401c9abf3b09af, run 2026-11-05)

BOOK variant reproduces the lake R_book60 on all 3,010,580 rows. Selection on 2004-12, test on 2013-21 (paired, same trade).

| | MINE (chosen, in-sample) | VERIFY mean | block bound | day bound | years + | max year share | verdict |
|---|---|---|---|---|---|---|---|
| H1 per setup | +0.125 | **+0.331** | −0.023 | +0.165 | 7/9 | **0.71 (2020 +2.32)** | WEAK |
| H2 per ATR quintile | +0.142 | −0.259 | −0.601 | −0.346 | 3/9 | 0.57 | STOP |

H1 choices: 14 setups → NONE (no stop), L43 / L43🔇 / G3·LEAD → BE1, 🎯≥4 → F5, the rest BOOK. Every F5 / BE1 choice failed
on VERIFY (−1.1 … −1.6); the H1 gain is the NONE choices, 71 % of it in 2020. H2: ATR q5 → F5 gave −1.74 on VERIFY.

Uniform variants, all Edge trades, x vs BOOK (pp): 2004-12 · 2013-21 · 2022-26 prod
- F5 −0.32 · −0.79 · −0.97 · F8 −0.16 · −0.48 · −0.64 · F10 −0.09 · −0.29 · −0.45 · ATR2 −0.43 · −0.56 · −0.79 · ATR3 −0.21 · −0.21 · −0.43
- BE1 −0.35 · −0.84 · −0.90 · CH3 −0.29 · −0.64 · −0.76 (break-even and chandelier stop out 78-86 %)
- F20 +0.04 · +0.14 · +0.36 · F25 +0.06 · +0.18 · +0.61 · NONE +0.17 · +0.48 · +1.01 (p5 −26..−29 vs −15; NONE 2008 −4.09, 2019 −0.72; 2009 +3.57, 2020 +2.26)
- Return per hold-day: tight stops are lower too (VERIFY F5 0.016 vs BOOK 0.025 %/day) — freed capital does not compensate.
- Market-wide 2 % sample: NONE +0.10 / +0.24 vs Edge +0.17 / +0.48 — reversal setups gain more from room than the market.

Reading: no setup needs a tighter stop; every tightening loses in all three eras and all price bands. Wider / no stop is
per-trade better but buys crash-and-recovery beta (2008 −4.1, 2009/2020 +3.6/+2.3, p5 −26 %) — a per-trade mean cannot
decide it; only an account-level test (slots, drawdown) can. Post-hoc, not a rule.
