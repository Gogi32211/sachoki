# RS_TURN_SEQ3_V1 — 🔻💪 → 🔺 → 🔺

Sealed 2026-10-22, seal `5b7245657913625e`, k = 2. Code, spec and `out.txt` are in `research_out/rs_turn_seq3_v1/`.

**Census.** Eligible liquid bars give these counts:

| cell | definition | n |
|---|---|---:|
| SEQ3 | 🔻💪 → 🔺 → 🔺 | 4,054 |
| STOP | 🔻💪 → 🔺 → not 🔺 | 6,375 |
| SEQ3 without RS | 🔻 → 🔺 → 🔺 | 6,180 |

The $21-89 band has about 1,000 SEQ3 events per window.

## Verdict: 0 / 2

| $21-89 | MINE Δ | VERIFY Δ | VERIFY CI | placebo p (V) | VERIFY years | verdict |
|---|---:|---:|---|---:|---|---|
| A: SEQ3 − 🔺 with no bottom | +0.08 | +0.80 | [−0.94, +2.44] | 0.29 | +0.63 / +0.35 / +1.72 | NULL |
| B: SEQ3 − STOP (PIT) | −0.07 | +1.78 | [−0.24, +3.68] | 0.026 | +0.79 / +3.21 / +1.50 | NULL |

- **B is a VERIFY-only effect.** All three VERIFY years are positive, but MINE is flat at −0.07 and the CI includes 0 at α/2. The 2022-23 bear market shows nothing, so this may be the 2024-26 regime rather than the sequence.
- **Other bands go the other way.** $89+ is −0.62 and $8-21 is −3.10.
- **Reading.** The second 🔺 is not a reliable confirmation.

## Descriptive, no verdict

**Without RS the sequence is a trap, and it has now been seen twice.**

| 🔻 → 🔺 → 🔺 without RS, $21-89 | Δ | CI | placebo p |
|---|---:|---|---:|
| MINE | −0.61 | | 0.15 |
| VERIFY | −2.17 | [−3.28, −1.10] | 0.000 |

Its VERIFY years are 2024 −1.37, 2025 −3.83 and 2026 −0.87. RS_TURN_ADJ_V1 showed the same shape for the two-bar version: −1.16 in VERIFY, p 0.002. Both observations came from VERIFY reads that were not registered for this question. A confirmatory test would therefore be a second look at the same data, and needs fresh data, the forward period, to be clean.

**The PIT cost of waiting** compares all 🔻💪 bars entered at their next open against SEQ3 entered after the second 🔺:

| band | MINE | VERIFY |
|---|---:|---:|
| $21-89 | −0.29 | +0.60 |
| $8-21 | −1.47 | −2.61 |
| $89+ | −1.71 | −1.27 |

Waiting for two 🔺 costs money in 5 of 6 cells. The one exception is $21-89 in VERIFY, the same regime where B looked positive.

## Expectation check

- **A NULL or negative:** ✔ (NULL)
- **B NULL:** ✔
- **Waiting costs ≥ 0.6 pp in $21-89:** ✘. It costs −0.29 in MINE and is +0.60 in VERIFY. In the other bands it costs 1.3-2.6 pp.

## Consequence

- **Builds.** Nothing is built.
- **Practical reading.** 🔻💪 → 🔺 → 🔺 is not a buy signal. The 🔻💪 bar's own next open is still the better entry, except possibly in $21-89 during a bull regime, which is unproven.
- **Strongest new hypothesis.** "Without RS, a bottom that turns into markup is a trap", seen at both two and three bars.
