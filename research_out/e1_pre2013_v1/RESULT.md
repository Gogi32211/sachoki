# E1_PRE2013_V1 — 1/2: H1 SUPPORTED · H2 NULL

**Seal:** c253e5b123fdbce9

**Event.** E1 = earnings reaction ≥ 2.95 ATR over SPY. Buy at the next open and hold to the Book exit.

**Measure.** Market-excess M = Book-exit return minus the same-day mean over eligible bars.

| | MINE 2004-08 | VERIFY 2009-12 | pooled | block bound (α 0.025) | years | verdict |
|---|---|---|---|---|---|---|
| **H1** E1 vs market | **+1.34** (median −0.82, top-20 removed +0.40) | **+0.34** (median −1.60, top-20 removed −0.83) | **+0.93** | **+0.32** | 8/9 (only 2009 negative) | **SUPPORTED** |
| H2 E1 − same-size shock without a report | +1.95 | −0.60 | +1.07 | −0.20 | — | NULL |

**Coverage.** H1 has 2,299 events, 931 days and 1,067 tickers. A2 +0.92 (+1.24 / +0.47).

## Notes

- **E1 replicates on the out-of-sample years 2004-12** (found on 2013-23: +1.46).
- **It is a right-tail edge.** The median is negative and the mean is carried by a minority of large winners. A 10-slot account therefore captures little of it, which matches the weak E1-only arm in SYSTEM_V1.
- **VERIFY 2009-12 is weaker** and depends on the top-20 tickers.
- **The earnings-specific contrast (H2) does not replicate.** In 2009-12 a same-size shock without a report did as well (+0.95), during the post-2009 rebound.
- **Price band:** $8-21 +1.81, $21-89 +0.57, ≥ $89 +0.26.
- **Report timing:** AMC +1.59, BMO +3.19, no cue +0.74.

## ⚠️ Erratum (2026-11-29, after the run)

The spec's honesty line "per-event E1 outcomes on 2004-12 have never been computed" is **wrong**.

- **What already existed.** EARN_E1_DEEP_V1 (2026-11-23, seal d531f1719fb627d3, result a8d5c933) had already read E1 on 2004-12: M +0.875, block bound +0.17, 8/9 years.
- **Why it was missed.** The note was in memory, but its MEMORY.md index line was cut off because the index exceeded its size limit (fixed today).
- **Consequence.** This study is a re-run of the same years with the same definition (+0.93, consistent), not new out-of-sample evidence. The 2004-12 replication of E1 stands on EARN_E1_DEEP_V1.
