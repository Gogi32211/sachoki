# EXEC_1545_V1 — is the paper pullback entry executable? (sealed 2026-11-02, k = 1)

**Question.** Paper books (📘 STRICT, 📗 FULL, 📙 SHADOW) buy the close of the first bar in D+1..D+5 that undercut the fire
bar's low and closed green. "Closed green" is known only after the close. The executable rule decides 15 minutes before
the close (15:45 ET; 12:45 on half days) from the intraday state and buys market-on-close. How much does the paper rule
overstate the result per fire event?

**Frame.** Events = EXIT_COMPARE_V1's construction (live setups, liquid, no recon days), fires 2021-10-04..2026-07-20.
Intraday state from `data/studio_15m.duckdb`, scaled to the daily basis by the same day's open ratio. A day counts only if
the 15m open is within 0.5 % of the daily open and the session's last bar is 15:45 or 13:00. An event counts only if every
bar the rule may look at counts.

**Policies** (same events, same Book exit: 15 % stop, ATR×12 trail, 60 bars, gap-aware, 15 bp per side):
- **P0 paper:** low ≤ low[D] and close > open → buy close; close ≤ structural stop → no trade.
- **P1 executable:** low-before-the-last-bar ≤ low[D] and price 15 min before close > open → buy the close (MOC);
  that price ≤ structural stop → no trade.
- **P1b** (descriptive): P1's decision, bought at the 15:45 price.

Event result = trade return, or 0 when there is no trade, so missed and false entries both count.

**First test.** Coverage: at least 70 % of P0 trades must sit in eligible events, else STOP.

**H_GAP** (one-sided, α 0.05, day-clustered bootstrap over fire dates): mean(r_P0 − r_P1) per event.
- **MATERIAL_GAP:** mean ≥ +0.25 pp, 5 % quantile > 0, positive in both halves A (2021-10..2023) and B (2024..2026-07).
- **NEGLIGIBLE:** the 5-95 % interval lies inside ±0.25 pp.
- **EXEC_BETTER:** the mirror of MATERIAL_GAP.
- **Otherwise:** INCONCLUSIVE.

**Descriptive.** Agreement table, per-trade means and medians and fill rates, P1b, per-day sums, price bands, halves, setups.

**Decision it feeds.**
- **MATERIAL:** paper results of all three books are overstated. A live watcher deciding at 15:45 becomes necessary, and
  the setups' expectations go down.
- **NEGLIGIBLE:** close entry is honest. The watcher is for visibility only.
