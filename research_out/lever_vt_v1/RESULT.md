# LEVER_VT_V1 — H1 WEAK · H2 NULL

Seal fc8ab136dab70d14.

**Rule:** SPY at min(cap, 16 % / rv20).
- Cash earns T-bill; leverage pays T-bill + 1 %.
- Rebalancing costs 2 bp per unit of weight change.

**Main table** (CAGR % / maxDD %, excess vs SPY TR in brackets)

| | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 |
|---|---|---|---|
| SPY TR | 4.78 / −55.2 | 16.51 / −33.7 | 12.13 / −24.5 |
| VOLTGT cap 1 | 5.91 / −35.3 | 14.81 / −17.5 | 10.45 / −20.1 |
| **H1 cap 1.5** | **6.24 / −37.0 (+1.46)** | **16.74 / −18.7 (+0.23)** | 11.77 / −19.9 (−0.36) |
| H2 cap 2.0 | 6.95 / −37.6 (+2.17) | 16.02 / −21.8 (−0.49) | 11.41 / −20.3 (−0.72) |
| const. same avg weight (H1) | 4.64 / −62.4 | 19.07 / −38.9 | 13.08 / −28.9 |

**Average weight:**
- H1: 1.12 / 1.25 / 1.14;
- H2: 1.22 / 1.42 / 1.20.

**Verdicts:**
- **H1 WEAK.** Both windows beat SPY, but VERIFY is only +0.23 (< +1.0). The monthly bound is −0.16.
- **H2 NULL.** VERIFY −0.49.

**Placebo (rotated vol calendar), median excess:**
- H1: MINE −1.11, VERIFY +1.92.
- H2: MINE −2.26, VERIFY +3.25.
- In the 2013-21 bull market, random leverage earned more than timed leverage.

**Reading.**
- H1 gives SPY-level return with a far smaller drawdown: −37 vs −55 in 2004-12, −19 vs −34 in 2013-21.
- In 2008 it lost −22 % vs SPY −37 %.
- Timing is a risk tool, not a return tool:
  - constant leverage at the same average weight earns more in 2013-21 (19.1 %) but with drawdowns of −39…−62 %;
  - a random calendar also earns more in 2013-21.
- In calm bull years it lags slightly (2020, 2025).
- Variants (descriptive): target 20 % → 6.65 / 19.58 / 12.42 CAGR. This is post-hoc and cannot be picked now; it is a forward-test candidate only.
