# VOL7_SPIKE_VETO_V1 — H1 STOP, H2 HIT_ONLY: after a volume spike the stock MOVES LESS in both directions; it is not a worse trade (seal 8c86464c104e38d3, k = 2)

**Window.** Confirmed on 2022-26 with production VOL7 (2004-21 was seen). Universe: 2.34 M bars with ATR ≤ 10 %.

| test | n / days / tickers | HIT lift (+15 % first) | halves 22-23 / 24-26 | block bound | A2 | A2 median | A2 halves | A2 block | verdict |
|---|---|---|---|---|---|---|---|---|---|
| H1 M6 (≥ 5× volume) | 14,930 / 1,110 / 3,009 | **−3.89** | **−0.67** / −5.69 | −2.33 | −0.33 | −4.01 | +0.38 / −0.90 | +0.28 | STOP (2022-23 > −1) |
| H2 MR+ consensus | 5,308 / 1,085 / 1,901 | −2.92 | −1.22 / −3.71 | −1.07 | **−0.06** | −3.67 | +0.79 / −0.82 | +0.93 | HIT_ONLY |

Context, 2004-21 (seen): M6 HIT −4.6 with A2 **+0.23**; MR+ HIT −7.4 with A2 **+0.18**. Over 20 years the Book exit is never
negative.

**Post-hoc audit** (AUDIT_TWOSIDE.json, 2022-26, minus the cell):

| | +15 % first | −15 % first | neither in 60 bars |
|---|---|---|---|
| M6 | −3.8 | −1.5 | **+5.4** |
| MR+ | −2.7 | −3.3 | **+6.0** |
| M5 | −2.2 | −1.4 | +3.6 |
| M1-M2 | +0.2 | +0.3 | −0.5 |

After a spike, BOTH barriers are hit less often. The stock calms down relative to its ATR-quintile peers, which means the event
is followed by less movement, not by a down move. The spike bar's own ATR change is small (median ATR_t / ATR_t-1 1.05 for M6),
so this is post-event volatility decay rather than a matching artefact.

**Verdict.** There is no veto. An extreme volume spike predicts fewer large moves in either direction (useful as a "this name
will be slow" note), not a losing trade. The Book exit is ≈ 0 on 2022-26 and positive on 2004-21. Nothing changes in the
Brain or V4.
