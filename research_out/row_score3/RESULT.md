# ROW_SCORE3 — scores A / B / C from per-row token + sequence points (descriptive, 2026-11-29)

67 rows, 1,415 tokens with 20-year coverage (score/meta rows excluded); tiers ±1/±2 on own-ticker excess, 2004-12 and 2013-21; sequences
2/3/4 bars in exclusive rows. Score = Σ row votes. 2022-26 untouched by the points.

| score | own-ticker excess top−bottom decile 2022-26 (in-sample 04-21) | RAW top − bottom 2022-26 | RAW 04-21 (in-sample) | RAW by year 2022 / 23 / 24 / 25 / 26 |
|---|---|---|---|---|
| A (20 d) | +1.27 (+1.32) | **−0.07** (win 49 % vs 49 %) | +0.72 | +1.37 / −0.55 / +0.40 / −0.82 / +0.06 |
| B (−8 %) | +0.88 (+1.08) | **−0.77** | +0.49 | +1.57 / −0.64 / +0.15 / −1.71 / −0.91 |
| C (+10/−7) | +0.60 (+0.81) | **−0.23** | +0.64 | +0.75 / −0.35 / −0.17 / −1.24 / −0.14 |

⚠️ The own-ticker yardstick is NOT tradeable: it subtracts each ticker's mean over the WHOLE period (future included). With a
lookahead-free baseline (the ticker's own matured trailing 250-bar mean) the spread is still +1.4 but the raw spread is ≈ 0 → the score
mostly flags stocks whose own recent returns were poor (their baseline is low), not bars that make more money.
Verdict (descriptive): none of A / B / C picks more profitable trades in 2022-26; in-sample 2004-21 raw +0.5…+0.7 did not carry over.
The L5 "11/11 tiers held" (ROW_TIERS_DESC) used the same flawed yardstick.
