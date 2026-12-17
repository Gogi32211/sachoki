# LEVER_VT_V1 — managed SPY with leverage (sealed 2026-12-18, k = 2, α 0.025)

**Rule.** w = min(cap, 16 % / 20-day realised vol of SPY), using data up to t−2. The position is set at the close of t−1.
- The cash part (1 − w) earns the 13-week T-bill (US Treasury daily bill rates).
- The levered part (w − 1) pays T-bill + 1 %/yr.
- Each rebalance costs 2 bp × |Δw|.

**Hypotheses.** H1 cap = 1.5; H2 cap = 2.0.

**First test.** MINE (2004-12) excess CAGR vs SPY total return < +1.0 %/yr → STOP.

**SUPPORTED** requires all of:
- excess ≥ +1.0 %/yr in MINE and in VERIFY (2013-21);
- maxDD not worse than SPY's by more than 5 pp, in MINE and in VERIFY each;
- block-bootstrap bound of the monthly excess over MINE ∪ VERIFY > 0.

**Descriptive.**
- VOLTGT cap 1 (prior study);
- constant leverage at the same average weight, to separate timing from leverage;
- shifted-calendar placebo;
- variants: target 12 / 20 %, rv60;
- crises and HOLDOUT 2022-26.

**Data contract.**
- SPY: 1D open/close and ex-dividend dates, as in every SPY TR study. One row per date.
- T-bill: 5,993 Treasury days from 2003-01-02 to 2026-12-16, forward-filled onto SPY days; the run logs any gaps. The yield is published the same day, and the rule uses it only for the day's financing, not for the signal.

**Known weaknesses.** See spec.json: the 16 % target was set earlier on 2004-21; the borrowing rate is an assumption; ETF/futures implementation is not modelled.

**α:** 0.025 = 0.05 / k, one-sided, per H. **Review:** independent, nothing material.
