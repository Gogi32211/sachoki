# SPIKE_RETEST_V1 — sealed 2026-11-03 (Protocol v2.1)

**Origin.** User, 2026-11-03: after a volume spike, the price often comes back to the spike candle soon after and closes
above it again. Built first as the ↩️ Spike-Retest tab (eae567a); this test measures the tab's 1D default definition.

**Prior.** VBB_RETEST_V1 (body zones of volume-peak bars, 90-bar life, 2021-26) 0/8, best +0.32 not significant;
SHELF_BREAK_V1 retest −0.42 MINE. New here: x3 spike, first retest within 10 bars, 20 years.

**Detector** (`detect.py`, frozen): spike = volume ≥ 3 × avg_vol_20d; spikes ≤ 2 bars apart = one episode, the candle is
its biggest multiple so far; after the candle a close above the top, then within 10 bars of the episode's last spike the
first bar with low ≤ top and close > top = RETEST (run above the candle ≥ 2 %); a close below the bottom first kills it.
ABOVE = same scan, close > top and low > top (held above, no touch). Causal; entry next open (Book21).

| Test | Estimand | Side |
|---|---|---|
| H1 | mean A2, RETEST, zone high–low | + |
| H2 | mean A2, RETEST, zone body | + |
| H3 | H1 A2 − mean A2 of ABOVE in the same month × price band | + |

k = 3, α = 0.05/3 one-sided. First test: MINE mean < +0.25 → STOP that arm.
Windows: MINE 2004-12, VERIFY 2013-21 (purged), HOLDOUT 2022-26 descriptive.
Verdict: verdict_v2 (SUPPORTED ≥ +0.5 pp, block bound > 0, MINE and VERIFY > 0, ≥ 12/18 years, ≤ 0.25 year share,
≥ 200 days, ≥ 100 tickers; WEAK ≥ +0.3 and day bound > 0; else NULL).
Descriptive: spike alone, ABOVE raw, undercut, depth, run, spike multiple, price bands, median / win / tail.
Out of scope: 4H / 1H (no 20-year intraday frame).
