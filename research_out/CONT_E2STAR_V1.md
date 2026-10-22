# CONT_E2STAR_V1 — ▽△ 🔺 + E2★ on the same bar

Sealed 2026-10-22, seal `46988392e53f9662`, k = 2. Code, spec and `out.txt` are in `research_out/cont_e2star_v1/`.

**Definitions.**

- **E2★.** The PHYS spring energy is released. Over 15 bars the ATR is compressed below its EMA50, and that compression is more than 1.6× its 50-bar median. The previous bar was "loaded", and today's range is more than 1.5 × EMA50(ATR).
- **🔺.** The close sits in the top 40 % of the 25-bar range, on an up day that closes in its upper half.
- **Both together.** A squeeze release that closes strong.

**Census.** Liquid bars from 2021-10 to 2026-07:

| cell | n |
|---|---:|
| CE (🔺 + E2★) | 13,381 |
| 🔺 only | 435,032 |
| E2★ only | 47,829 |

## Verdict ($21-89): 0 / 2

| | MINE | VERIFY | VERIFY CI | VERIFY years | verdict |
|---|---:|---:|---|---|---|
| A: CE vs matched control | +0.76 | +0.38 | [−0.88, +1.57] | −0.86 / +0.00 / +1.85 | NULL |
| B: CE − 🔺 only | +0.76 (placebo p 0.006) | −0.04 (p 0.89) | [−1.21, +1.10] | −0.89 / −0.83 / +1.50 | NULL |

The squeeze release adds nothing to a 🔺 in the $21-89 band. Its MINE gain (+0.76) vanished in VERIFY.

**Energy, not direction.** The mean |ret| of CE in $21-89 VERIFY is 16.4, against 15.3 for 🔺 only. The release makes the move bigger in both directions, as V3-A and ⚡CHARGED found before.

## Descriptive, no verdict — the effect flips with price

| CE | MINE adj | VERIFY adj | VERIFY CI | VERIFY years | CE − 🔺 only, VERIFY |
|---|---:|---:|---|---|---:|
| $8-21 | +1.26 (n 788) | **+3.62** | [+1.36, +6.09] | +2.15 / +2.34 / +6.79 | **+2.59**, placebo p 0.000 |
| $21-89 | +0.76 | +0.38 | [−0.88, +1.57] | −0.86 / +0.00 / +1.85 | −0.04 |
| $89+ | −0.11 | −0.73 | [−1.80, +0.36] | −0.78 / +0.92 / −1.86 | **−1.33**, placebo p 0.000 |

- **Cheap names.** A squeeze release into markup looks good in $8-21: all three VERIFY years are positive.
- **Expensive names.** It looks bad in $89+.
- **Caveats.** MINE does not confirm $8-21: its incremental effect is +0.47 with p 0.55, on only 788 events. 2026 carries a large part of the $8-21 effect (+6.79), and the $8-21 band is where lottery-like tails live.
- **Status.** This is a hypothesis generated on VERIFY data. Like the no-RS trap, it can only be confirmed on forward data.

## Expectation check

- **A NULL or negative:** ✔ (NULL)
- **B NULL:** ✔
- **CE bigger in size, not better in mean:** ✔ (in $21-89)

## Consequence

- **Builds.** Nothing is built.
- **Practical reading.** 🔺 + E2★ is not a buy signal in the book's core band.
- **Open hypothesis.** The $8-21 / $89+ split is open, and could be sealed as a forward test like NORS_TURN_TRAP_FWD_V1.
