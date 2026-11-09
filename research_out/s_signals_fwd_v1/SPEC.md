# S_SIGNALS_FWD_V1: forward read of the 196 saved ⭐ signals

**Sealed** 2026-11-10. User: "ki, daluqe". Protocol v3, k = 3, α = 0.05/3. FORWARD ONLY.

## Why forward only
- 195 of the 196 signals use atoms that exist only since 2021, which is the miner's own selection era.
- Both 2021-23 and 2024-26 were seen before the signals were saved: the median fell from +5.85 to +2.72, and the rank ρ between the two windows is −0.14.
- That leaves no clean history to test on.

## Frozen inputs
`frozen_signals.json` (sha256[:16] ba4c53d7cb37eabd) holds, for each signal:
- code, terms and labels;
- level_2021_26, which sets its tercile (66 / 65 / 65);
- phase from the S_DRAMATURGY_V1 part C lift map: turn 48, late 16, rise 28, pre-turn 3.

## Window
- Fires on 2026-11-10 … 2027-11-09.
- Outcome: Book60, market-excess = R − the same-day mean of eligible bars. Matured fires only.
- Interim read (descriptive only): on or after 2027-05-10.
- Final read: on or after 2028-02-07.

## Hypotheses (claimed side +)
- **H1:** the union of all 196 signals (one ticker-day counts once). Measure: pooled mean A.
- **H2:** the in-sample ranking carries forward. Measure: per day, top-tercile fires − bottom-tercile fires.
- **H3:** the phase role carries forward. Measure: per day, turn-phase fires − late-phase fires.

## Bar
**CONFIRMED** requires all of:
- Δ ≥ +0.19;
- block bound > 0 (mean block 20, α 0.05/3);
- ≥ 150 event days (for H2 and H3, paired days);
- ≥ 100 tickers (for H2 and H3, in each arm).

Anything else is **NOT_CONFIRMED**. Nothing changes in the Brain or the UI from this study; a CONFIRMED result goes to the user as a proposal.

## Descriptive
- H1 against a day × band × ATR-quintile cell;
- top 20 tickers removed;
- bands and months;
- per-signal top 15 and bottom 15;
- all four phase arms.

## Caveat
Atom code can change after the seal (V4 weights, SHAPE, LS …). The read uses the lake as built on the read date and must list any atom whose definition changed.

## Pipeline check
`--dryrun` on 2024-01-02 … 2026-08-31. These dates are in-sample, so the run only verifies the code; it is not evidence.
