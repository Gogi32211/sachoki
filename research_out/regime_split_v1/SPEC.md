# REGIME_SPLIT_V1 — sealed 2026-11-07 (Protocol v2.1)

**Question.** This follows REGIME_ANALOG_V1, which passed 0/6 on days like today's. The user asked to test the rest of 2004-21 split into two segments.

**Segments.** Both come from market variables only (`segments.py`). Today-like ANALOG days are left out.

| segment | rule | days | episodes |
|---|---|---|---|
| STRESS | SPY < EMA200 **or** SPY 20-day volatility above its 70th percentile | 1274 | 24 |
| BROAD | the rest of the non-analog days: SPY +6 %, calm, breadth 73 % | 2239 | 26 |

**Signals.** HB15, G3-gap, Washout, T1-CapBounce, D+L1 and Atomic, each tested in both segments. That makes k = 12 at α = 0.05/12. Coil-Floor is a control and is not counted.

**First test.** A signal STOPs in a segment if MINE < +0.25 or if it has fewer than 30 fires there.

**Bar.**
- Mean ≥ +0.5, with the block bound > 0.
- MINE > 0 and VERIFY > 0.
- ≥ 60 % of episodes positive.
- ≥ 150 days and ≥ 100 tickers.
- In STRESS, no single year may carry more than 40 % of the result.
- The SEGMENT_SPECIFIC label additionally requires beating the 95th percentile of the placebo set (the segment calendar shifted in time).

**Caveat.** The FAR read from REGIME_ANALOG_V1 was already seen, and it overlaps STRESS. For any pass, the final judge is a forward read.
