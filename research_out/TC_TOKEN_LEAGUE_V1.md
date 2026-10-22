# TC_TOKEN_LEAGUE_V1 — which TC / TC-W tokens are stronger?

Sealed 2026-10-22, seal `40394153c3fe8e22`. Code, spec, `out.txt` and `token_table.csv` (every token in both windows) are in `research_out/tc_token_league_v1/`.

## Design

- **Scope.** The study scores 7.9 M token events across 180 tokens.
- **Measure.** Each event gets a long book-exit return, minus a matched control on date × band × ATR quintile.
- **Ranking.** Tokens are ranked on MINE (2021-10..2023) by day-clustered t and cut into five groups.
- **Test.** VERIFY (2024-01..2026-07) asks one question per timeframe: does G5 beat G1, and does ρ(MINE t, VERIFY adj) exceed 0? That gives k = 2.

## Verdict ($21-89): 0 / 2

| ladder | eligible tokens | VERIFY G1..G5 | G5−G1 | ρ (p) | verdict |
|---|---:|---|---:|---:|---|
| daily | 84 | +0.10 −0.10 +0.17 −0.13 +0.10 | +0.00 [−0.62, +0.64] | +0.14 (0.11) | NULL |
| weekly | 55 | −0.09 +0.17 +0.31 +0.24 −0.18 | −0.09 [−0.95, +0.71] | +0.06 (0.34) | NULL |

The MINE ranking does not carry into VERIFY. Every group is within ±0.3 pp, which means no TC token family is measurably stronger than another for a long book exit.

## Descriptive, no verdict

- **$8-21 weekly ladder.** G5−G1 is +0.90 [+0.22, +1.64] and ρ is +0.32 (p 0.013). 2026 is flat at +0.00. This was registered as report-only, so it is a hypothesis for a future sealed test, not a finding.
- **$8-21 daily ladder.** G5−G1 is +0.28 and ρ is +0.05.
- **Named candidates, $21-89 daily, VERIFY.** None has a CI that excludes 0, and the reversal-candle prediction failed. 2BR↑ was in MINE's weakest group.

| token | VERIFY n | adj | CI |
|---|---:|---:|---|
| EXH↑ | 382 | −0.12 | [−3.46, +3.36] |
| ISL↑ | 1,735 | +0.67 | [−2.04, +2.96] |
| KRB↑ | 371 | −0.40 | [−3.15, +1.86] |
| 2BR↑ | 2,285 | +1.91 | [−1.66, +4.34] |

- **Same sign in both windows ($21-89 daily, |adj| largest).** With 84 tokens, a few of these are expected by chance.
  - Weak bullish trend confirmations: MKST↑ (−0.46 / −1.05), DMA21↑ (−0.68 / −0.38), HAM↑ (−0.33 / −0.42), UBO↑ (−0.26 / −0.39), TMA↑ (−0.21 / −0.39).
  - Mild positives: BB↑ (+0.96 / +0.71) and GAP↓ (+3.12 / +0.79).
  - The pattern fits the book's law of strength-chase versus buying weakness, but none of these is significant.

## Expectation check

- **Both ladders NULL:** ✔
- **Indicator crosses near 0:** ✔
- **Reversal candles strongest:** ✘
- **ρ below 0.2:** ✔

## Consequence

No measured weights exist. V5 stays flat at +5 / −5 as a display score, and nothing is built.
