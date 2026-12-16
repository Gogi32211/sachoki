# DELTA_SIG_V1 — 1/2: H1 absorb_bull NULL · H2 spring SUPPORTED (fragile — see audit) (seal 1a9335afbe1a4af3)

App candle-delta signals (backend/delta_engine, parity with app DB 99.97 %), liquid-500, Book21 market excess, entry next open; cell day × band × ATR q × r60 tercile.

| | MINE 04-12 | VERIFY 13-21 | block bound | HOLDOUT 22-26 | years + | median x | verdict |
|---|---|---|---|---|---|---|---|
| H1 d_absorb_bull (ULTRA +15, V4 +5, TURBO +6) | +0.20 | +0.14 | −0.12 | −0.17 | 12/18 | −0.53 | NULL |
| H2 d_spring (TURBO +6) | +0.34 | +0.62 (placebo p95 0.45) | +0.03 | +0.54 | 11/18 | −0.57 | SUPPORTED |

Descriptive (no verdict; family bound α 0.05/8): VERIFY strong −0.12, div_bull +0.35 (bound +0.03), cd +0.03, surge −0.06, blast −0.04, vd_div −0.04; bear side absorb_bear and upthrust go the WRONG way (+0.23 / +0.29 better, not worse).

**Post-hoc magnitude audit (AUDIT_POSTHOC.json — cannot change the verdict):** spring is a crisis/tail effect.
- Median x −0.57, only 47 % of fires beat their cell; top 5 % of rows carry > 100 % of the sum.
- Years: 2008 +1.4, 2009 +1.3, 2020 +4.0, 2018 +1.6; 2010-15 all negative. VERIFY without 2020 +0.19; MINE+VERIFY without 2008/09/2020 +0.11; dropping the 20 best tickers +0.06.
- Winsorised 1/99: +0.30 / +0.49 / +0.57 (HOLDOUT holds).
- Plain: spring 60d +2.26 % (median +2.46) vs +2.04 %; 10-bar ±1 ATR up-first 47.8 vs 50.4 % (no short-term turn).

Real 1m delta on fire days: absorb_bull dpct 0.012 vs 0.006 all, residual z −0.15; spring dpct −0.008 (46 % positive). The candle "absorption" is not real buying absorption.
