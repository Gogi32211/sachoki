# EMA_ZONE_RETEST_V1 — DESCRIPTIVE (2026-12-01): NULL — no variant beats the plain reclaim / all bars consistently

Example: CTAS Sep-Oct 2026 (EMA50 > rising EMA200, 14/15 days with low < EMA50 and close > EMA200, two EMA200 touches 09-23 / 10-02,
EMA9/20/50 compressed + volume 0.54-0.79×, reclaim close 10-08 → +6 %). h20 vs market, liquid-500:

| variant | 2004-12 | 2013-21 | 2022-26 | yrs > all bars |
|---|---|---|---|---|
| all bars | −0.07 | +0.15 | +0.53 | — |
| V1 first zone day | −0.20 | +0.42 | +0.53 | 13/23 |
| V2 reclaim after zone (≥ 3 zone bars) | +0.07 | +0.39 | +0.27 | 10/23 |
| V3 reclaim + EMA200 retest | +0.16 | +0.05 | +0.14 | 11/23 |
| V4 reclaim + 2 retests | −0.24 | +0.18 | +0.37 | 10/23 |
| V5 V3 + compression + quiet volume (the CTAS shape) | +0.32 | −0.57 | +0.14 | 9/23 |
| CTRL reclaim without zone | +0.04 | +0.32 | +0.54 | 13/23 |

Full universe the same picture (V2 +0.08/+0.37/+0.43 vs CTRL +0.12/+0.17/+0.44). The retest / two touches / compression filters
do not add; V5 flips sign between eras (n ≈ 1,000 per era). Only consistent trait: shallower 20-day drawdown (median −3.9…−4.3 vs
−4.3…−4.9 all bars, liquid 2004-21) — calmer uptrend names, not more return.

## + P89 inside the zone (run_p89.py, RESULT_P89.json) — user: CTAS has P89 bars (open < EMA89 < close) in the compression

| liquid-500, h20 vs mkt | 2004-12 | 2013-21 | 2022-26 | yrs > all |
|---|---|---|---|---|
| C all P89 | −0.10 | +0.12 | +0.34 | 9/23 |
| A P89 inside a zone episode | +0.19 | +0.22 | +0.59 | 13/23 |
| D zone-episode bar WITHOUT P89 (base) | +0.08 | +0.41 | +0.71 | 16/23 |
| E reclaim with a P89 in the last 10 bars | +0.25 | +0.25 | +0.37 | 12/23 |
| F reclaim without P89 | −0.06 | +0.49 | +0.21 | 10/23 |

Full universe: A +0.26/+0.23/+0.76 vs D +0.19/+0.37/+0.76; E +0.19/+0.28/+0.60 vs F +0.00/+0.43/+0.32.
→ The uptrend zone is what lifts P89 (all P89 ≈ 0, as in A_THEN_P89). Inside the zone P89 is no better than any other zone bar,
and P89 before a reclaim helps in 2004-12 and 2022-26 but hurts 2013-21 — not consistent. Compression adds nothing (A2 ≈ A).
