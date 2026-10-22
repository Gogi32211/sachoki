# TC_CONVERGENCE_V1 — Webull/Trading Central × every CSV signal

Sealed 2026-10-22, seal `310848ee2adebc0f` (spec.json hashed before any outcome was read). Code and spec live in
`research_out/tc_convergence_v1/`, and the artifacts are in `~/MASSIVE_DATA/TC_CONVERGENCE_V1/`.

## Part 1 — the map (descriptive, no k)

The study covers 2,921,536 liquid 1D bars from 5,241 tickers, dated 2021-08-09..2026-10-21. It crosses 462 of our marks with 196 TC marks.

- **Our marks.** 296 CSV flags from `bars`, 95 EDGE masks with at least 200 fires, SHAPE, L-BAL, L-VX, OVD, VOL7, VOL bucket and EVIDENCE.
- **TC marks.** Daily TC tokens, and weekly TC tokens that stay active for the week after their stamp.

**The TC layer is NOT independent of ours**, unlike the September layer map, where 99 % of pairs fell inside 0.9..1.1:

| same-bar lift, pairs with ≥200 co-occurrences | 5 % | 25 % | median | 75 % | 95 % | ≥1.5 |
|---|---:|---:|---:|---:|---:|---:|
| daily TC | 0.20 | 0.72 | 1.13 | 1.93 | 4.71 | 36 % |
| weekly TC (active week) | 0.41 | 0.88 | 1.01 | 1.21 | 2.19 | 14 % |

Most of the strongest links are definitional, meaning the same price event is counted twice:

| our flag | TC token | lift |
|---|---|---:|
| P66 | MA200↑ | 16.6 |
| D66 | MA200↓ | 16.9 |
| P3 | MA50↑ | 13.7 |
| D3 | MA50↓ | 13.9 |
| bb_brk | BB↓ | 29.6 |
| washout edges | RSI↑ (RSI back above 30) | 18.4 |
| d_upthrust | SS↓ | 13.4 |
| TZ_FLIP | UBO↑ | 13.4 |

**Daily TC is dense.** A bullish TC token prints on 47 % of bars, and a bearish one also prints on 48 % of bars. In the t-2..t window, 98 % of edge fires carry some TC event. So "TC confirms" is nearly always true and cannot separate good fires from bad ones.

**Edges sit at a daily/weekly divergence.**

- **Daily.** Edge fires lean to TC bull on the same bar: 1.22× for any bullish token against 0.78× for any bearish token. The strongest daily links are the reversal candles: EXH↑ 31×, ISL 10×, KRB↑ 9×, RSI↑ 7.6×.
- **Weekly.** Edge fires lean the other way. They occur in the week after a weekly bearish print at 1.33×, against 0.76× after a bullish print. They avoid weeks that printed weekly KST↑, STO↑, MA21↑ or MOM↑, at lifts of 0.36-0.44.

In plain terms, the book buys a daily turn inside a weekly down-swing. That is the TC picture of "buy absorbed weakness".

**The display layers stay near 1.** SHAPE, UDN and VOL7 have align ≈ 0. L-VX leans to TC bear on the same bar, at 1.33 against 0.72, because volume events sit on down bars.

## Part 2 — sealed outcome test, k = 4 (book edge fires, $21-89)

- **Population.** 130,955 edge fires in the $21-89 band, with a 5-bar cooldown.
- **Contrast.** Δ = mean(control-adjusted book-exit return | X) − the same mean | NONE.
- **CI.** Day-clustered bootstrap at two-sided α 0.05/4.

| cell | VERIFY N (X / NONE) | Δ pp | CI | VERIFY years 24/25/26 | 6-yr sign | verdict |
|---|---|---:|---|---|---|---|
| CONV_D (TC bull t-2..t, no bear) | 9,384 / 1,089 | +0.30 | [−1.62, +2.14] | +0.82 / +0.57 / −0.84 | 3/6 | NULL |
| DIV_D (TC bear t-2..t, no bull) | 11,225 / 1,089 | +0.73 | [−1.23, +2.65] | +1.60 / −0.07 / +0.82 | 3/6 | NULL |
| CONV_W (last week bullish) | 17,872 / 16,866 | +0.24 | [−0.48, +0.92] | −0.06 / +0.51 / +0.23 | 4/6 | NULL |
| DIV_W (last week bearish) | 25,235 / 16,866 | −0.07 | [−0.73, +0.63] | −0.10 / +0.37 / −0.67 | 3/6 | NULL |

The result is **0 / 4**.

- **Weekly cells.** These are well powered: the CI half-width is about 0.7 pp. Weekly TC context, bullish or bearish, does not change what an edge fire returns.
- **Daily cells.** These are underpowered by construction, because only 2 % of fires have no TC event at all.
- **Other price bands.** The $8-21 and $89+ bands, reported descriptively, show nothing consistent.

## Expectation check

| registered expectation | result |
|---|---|
| 4/4 NULL | ✔ |
| CONV_D ≤ 0 | ✘ (+0.30, not significant) |
| DIV_D ≥ 0 | ✔ (+0.73, not significant) |
| weekly ≈ 0 | ✔ |
| map lifts mostly 0.8-1.25 | ✘ |

The map expectation failed because TC tokens are bar-level price events, the same kind as our CSV flags. Many of them are literally the same indicator crosses.

## What it means

- **TC is mostly a re-labelling.** It re-labels price events we already flag: MA crosses, BB, RSI 30, shooting star and up-thrust. Its genuinely new content is the candle and classic-pattern vocabulary.
- **TC adds nothing to the book's outcomes.** Neither TC confirmation nor TC divergence changes an edge fire's result, daily or weekly. This agrees with TC_EVENTS_V1, which found 0/24, a flat count ladder, and Δ −0.002 AUC.
- **Where it is useful.** It works as a descriptive reading layer. "A daily reversal candle inside a weekly bearish week" describes what our edges are.
- **Builds.** Nothing is built. The 📶 TC and 📶 TC·W rows remain display-only.
