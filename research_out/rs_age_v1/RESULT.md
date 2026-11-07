# RS_AGE_V1 — 2/3 SUPPORTED (seal bf9955257e255de8)

**Verdict.** How long a stock has been RS-intact predicts the next 60 bars, beyond 60-day momentum: each comparison is made inside the same date × ret60 quintile. The effect is mostly "**fresh RS is bad**". The first 1-20 days after RS turns intact behave like a broken RS. RS that has held for 21-250 days is the good part.

| | MINE | VERIFY | HOLDOUT | pooled | bound | years | verdict |
|---|---|---|---|---|---|---|---|
| H1 dose-response, daily IC | +0.004 (t 3.3) | +0.007 (t 5.4) | +0.021 (t 11.0) | — | — | — | — |
| H1 spread 121+ − 1-5 | +0.27 | +0.58 | +1.09 | +0.43 | +0.07 | — | **SUPPORTED** |
| H2 AGE ≥ 21 vs 1-20 (X2) | +0.38 | +0.58 | +0.58 | +0.48 | +0.26 | 15/18 | **SUPPORTED** (bar +0.3) |
| H3 entry on day 20, A | +0.10 | +0.47 | +0.60 | +0.29 | +0.03 | 13/18 | STOP (MINE < +0.25) |

**Buckets (X: excess vs RS-intact rows of the same date and ret60 bin).**

| age (days RS-intact) | MINE | VERIFY | HOLDOUT |
|---|---|---|---|
| 1-5 | −0.32 | −0.46 | −0.61 |
| 6-20 | −0.16 | −0.23 | −0.27 |
| 21-60 | +0.13 | +0.24 | +0.10 |
| 61-120 | +0.24 | +0.10 | +0.17 |
| 121-250 | −0.07 | +0.23 | +0.62 |
| > 250 | +0.03 | −0.24 | −0.01 |

The response is not monotone. The cut that matters is about 20 days, and the very old (> 250) bucket gives back.

**Context.**
- **Reference levels (raw A):** RS-intact rows +0.07 / +0.49 / +0.69; RS-broken rows −0.09 / −0.37 / −0.46.
- **Spread (21+ minus 1-5) by year:** positive in most years. 2009 is −1.01 (the junk rally); 2010 −0.14 and 2014 −0.25 are also negative. Bear years 2008 +0.54 and 2011 +0.46.
- **By SPY regime:** SPY↑ calm +0.63 / +0.73 / +1.40 is the strongest cell; SPY↓ volatile is about 0.
- **By market regime:** today-like ANALOG +0.48 / +1.04 / +1.30; STRESS +0.14 / +0.80 / +0.23; BROAD +0.70 / +0.32 / +0.78.
- **By price band:** all bands positive.
- **After RS is lost:**
  - a run of 1-20 days that ended: −0.10 / +0.10 / +0.05;
  - a run of 21-120 days that ended: +0.04 / +0.24 / +0.24;
  - losing RS is not itself a strong sell.

**Descriptive: 🏆RS-gated Edge setups, fresh (1-20) vs mature (21+) RS, 2013-21.**
- Mature is better for Cluster🏆RS (−0.44 → +0.23), RSI-Div🏆RS (−1.23 → +0.73), DualReclaim🏆RS (−0.90 → +0.14), QZ-Capit🏆RS (+0.23 → +0.62), D+L1🏆RS (+0.21 → +0.64) and Atomic🏆RS💎 (+0.19 → +0.35).
- Washout🏆RS goes the other way (+1.16 → +0.56).

**Implication (user decision; nothing changed).** Refine 🏆RS from "intact" to "intact for ≥ 21 days". This is a candidate Brain / gate refinement that needs a forward read, or a proposal via brain-proposal.
