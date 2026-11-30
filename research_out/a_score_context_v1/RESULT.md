# A_SCORE_CONTEXT_V1 — confluence, A-spike timing, breakout divergence (descriptive, 2026-11-30)

**Status.** Descriptive only. 2022-26 was seen and 2004-21 is in-sample. There are about 20 pre-listed cells, so one or two passes are expected by chance.

**Measure.** h20 market-excess M (same-day mean of eligible bars). A2 is the ATR-matched version. Each test is a daily series with a block bound at α 0.05.

**H1 — confluence on high A (dec10).** The interaction is (X inside dec10) − (X outside).

| X (2022-26) | Inside dec10 | Outside | Interaction | Block bound | Years + |
|---|---|---|---|---|---|
| SEQ⤴ | +0.91 | +1.10 | −0.19 | −0.41 | 2/5 |
| CONF≥10 | +0.21 | +0.70 | −0.54 | −1.05 | 1/5 |
| EDGE any | +0.12 | +0.61 | −0.47 | −0.62 | 0/5 |
| 4H rev | +0.16 | +0.60 | −0.47 | −0.65 | 0/5 |
| 1H rev | +0.16 | +0.69 | −0.51 | −0.70 | 0/5 |
| ENS fires | −0.01 | +0.38 | −0.38 | −0.94 | 1/5 |
| 🎬 2-4 | −0.14 | 0.00 | −0.11 | −1.26 | 4/5 |
| BUY≥60 | −0.73 | −1.72 | +1.26 | +0.88 | 5/5 |

- No row is *more* useful together with high A. On high-A bars the other signals add less than they do elsewhere, which suggests redundancy.
- SEQ⤴ is additive (+0.91 inside dec10), but only in 2022-26. In 2004-21 it is −0.05 inside.
- BUY≥60 passes the criterion mechanically, but it is not a booster. BUY≥60 is bad in 2022-26 (−1.72), and high A cancels part of that. Inside dec10 it is still −0.73.

**H2 — A spike** (dec10 ∧ A_t − max(A_t−1, A_t−2) ≥ 10).

| Comparison | 2022-26 | 2004-21 | Passes? |
|---|---|---|---|
| Spike vs gradual dec10 | +0.08 (bound −0.10, 3/5 years) | −0.11 | ✗ |
| Entry at close t+1 vs open t+1 (spike ∧ A_t+1 < A_t) | −0.28 (bound −0.34, 0/5 years) | −0.29 (0/18 years) | ✗ — reversed in every year |

- Spike ∧ A drop: open t+1 entry M +0.86 vs close t+1 entry M +0.62.
- Waiting a day costs about 0.28 pp, so the move happens on day t+1 itself.

**H3 — breakout** (close above the prior 20- and 55-day highs, volume ≥ 1.5×). Divergence = A decile − mean(B, C deciles); hi means ≥ +2, lo means ≤ −2.

| | Breakout | Off-breakout (control) |
|---|---|---|
| M of all, 2022-26 | −0.45 | 0.00 |
| Divergence hi − lo, 2022-26 | +1.14 (bound +0.001, 5/5 years, 2026 = +4.0) | +0.90 (bound +0.62, 5/5 years) |
| Divergence hi − lo, 2004-21 | +0.42 (bound −0.002) | −0.01 |
| Pattern A ≥ 0 ∧ B < 0 ∧ C < 0 vs rest, 2022-26 | −0.26 (bound −0.97, 2/5 years), 28 % of breakouts | — |

- The divergence is not specific to breakouts: the control shows it too. It is also era-bound.
- The user's sign pattern does not help.
- On breakouts, A deciles 1-4 are very bad (−1.1 to −2.5). The best deciles are 6-7 (+0.6), and dec10 is −0.52.
