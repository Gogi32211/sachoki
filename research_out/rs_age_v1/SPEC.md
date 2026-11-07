# RS_AGE_V1 — sealed 2026-11-07

**Question.** Does the number of consecutive days a stock has been RS-intact predict the next 60 bars, beyond 60-day momentum? This follows LEADER_BASE_V1, where holding the state beat its first day.

**AGE buckets.** 1-5 · 6-20 · 21-60 · 61-120 · 121-250 · > 250 days. Every comparison is made within the same date × P:ret60 quintile, among RS-intact rows (X). That is the momentum control.

**Hypotheses (k = 3, α = 0.05/3).**
- **H1 (dose-response).** The daily Spearman of bucket vs X is > 0 in both MINE and VERIFY, and X(121+) − X(1-5) ≥ +0.3, with a block-bootstrap bound > 0.
- **H2.** AGE ≥ 21 against AGE 1-20, same date × ret60 bin: ≥ +0.3.
- **H3.** The day AGE reaches 20, against all stocks that day (A): ≥ +0.5.

**First test.**
- H1 and H2 STOP if MINE X(21+) − X(1-5) < +0.15.
- H3 STOPs if MINE < +0.25.

**Descriptive.**
- What happens after RS is lost, by the length of the run that ended.
- By year, SPY regime, the three regimes, price bands, and 2022-26.
