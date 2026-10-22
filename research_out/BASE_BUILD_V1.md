# BASE_BUILD_V1 — does a multi-layer "base build" over 10 days precede the move?

Sealed 2026-10-22, seal `1402aed86db7a6fb`, k = 2. Code, spec, `out.txt`, and the post-hoc `audit.*` are in `research_out/base_build_v1/`.

The user's picture, from AMD 2026-03-09..04-01 before +165%, is that signals accumulate across layers for 7-10 days and together say a move is coming. It is measured as ONE ladder of seven axes. Each axis is read over the trailing 10 bars, and the score is how many axes are true:

| axis | condition |
|---|---|
| ① spring | E2 or E2★ on at least 7 of 10 bars |
| ② floor with RS | 🔻💪 or 🌀💪 at least twice |
| ③ edge families | conf_n ≥ 2 |
| ④ evidence | ⚖️ ≥ 4 on at least 6 of 10 bars |
| ⑤ absorption | L-VX tier ≥ 3, or a B/VB down bar |
| ⑥ base | 20-bar range ≤ 20 % |
| ⑦ RS now | RS intact at t |

The sample is 1.88 M liquid $21+ bars.

## Registered result: 2 / 2 PASS

**A, money** (adjusted book-exit return in pp, by rung):

| | ≤1 | 2 | 3 | 4 | 5+ | top − bottom | ρ | years |
|---|---:|---:|---:|---:|---:|---|---:|---|
| MINE | −0.97 | −0.10 | +0.26 | +0.46 | +0.51 | +1.48 [+0.98, +1.96] | 1.00 | 21 +4.99 · 22 +1.19 · 23 +1.61 |
| VERIFY | −0.85 | +0.08 | +0.14 | +0.41 | +0.94 | **+1.79 [+1.24, +2.36]** | 1.00 | 24 +2.03 · 25 +2.13 · 26 +0.97 |

The ladder is strictly monotone in both windows and positive in all six years.

- **Bands.** The $21-89 band gives VERIFY +2.28 [+1.57, +2.99]. The $89+ band gives VERIFY +0.82, and 2026 is −0.28 there.
- **Without axis ③.** Dropping the partly in-sample axis ③ still leaves the ladder monotone: MINE +1.08, VERIFY +1.68.

**B, move** (adjusted P(+4 ATR before −2 ATR in 20 bars), pp):

| | top − bottom | ρ | years |
|---|---|---:|---|
| MINE | +0.15 [−1.08, +1.35] | 0.20 | |
| VERIFY | +2.77 [+1.68, +3.80] | 0.70 | 24 +4.00 · 25 +3.55 · 26 −0.32 |

B passes by the registered rule, which only asked for the same sign in MINE. Honestly it is a **VERIFY-only effect**: MINE is flat.

## Post-hoc audit — what BASE actually is

This audit was run after the registered results were read. It is descriptive and carries no verdict.

| check | MINE | VERIFY |
|---|---|---|
| ⚖️ EVIDENCE alone, ladder top − bottom | **+1.68** [+1.05, +2.31] | **+2.19** [+1.16, +3.14] |
| BASE (registered) | +1.48 | +1.79 |
| BASE **inside RS = true** | +0.65 [−0.03, +1.31] | +0.28 [−0.54, +1.10] |
| BASE **inside RS = false** | +1.79 [+1.19, +2.43] | +1.58 [+0.92, +2.31] |
| BASE inside ⚖️ 4-9 | +0.59 [−0.02, +1.20] | +1.31 [+0.61, +2.04] |
| BASE inside ⚖️ 2-3 | +1.66 | +1.31 |

- **The book already measures this.** ⚖️ EVIDENCE alone separates as much as BASE, or more. It is already built and is on the Superchart.
- **When RS is intact, BASE adds almost nothing.** Accumulation does not make an RS-strong name better.
- **When RS is broken, BASE separates strongly and consistently** (+1.8 / +1.6). A weak name that builds a base is OK; a weak name without one is the trap. This agrees with the NORS_TURN_TRAP hypothesis.
- **Inside ⚖️ ≥ 4, BASE adds +1.3 in VERIFY but only +0.6 in MINE,** with a CI that touches 0. The increment over EVIDENCE is inconsistent.
- **Levels are modest.** The top rung is +0.94 above control, and the bottom rung is −0.85. As with ⚖️, the ladder identifies and vetoes; it is not a large alpha.

## AMD (illustration only — the case that defined the rule)

BASE was 5/7 for most of March (03-04→03-23). It reached 6/7 on 03-24..03-26 when the spring loaded, then **7/7 on 03-27, 03-30, 03-31 and 04-01**, right before the move.

## Expectation check

| expectation | result |
|---|---|
| B rises | ✔ in VERIFY, ✘ in MINE |
| A rises weakly | ✘ — it rose clearly, but mostly through ⚖️ and RS, which is ✔ in substance |
| ① spring and ⑥ base add size, not direction | ✔ — single-axis A1 +0.24, A6 −0.03 vs without |

## Consequence

The user's "whole picture" is real: accumulation across layers does order outcomes, monotonically in both windows. Its information is, however, largely what ⚖️ EVIDENCE already carries.

New and worth keeping:

- **A veto hypothesis.** Inside **RS-broken names**, the base build separates good from bad by about 1.6-1.8 pp in both windows. This also needs forward confirmation, because it was found post-hoc.

Builds: none by default. A "BASE n/7" display row may be proposed, but ⚖️ already covers most of it.
