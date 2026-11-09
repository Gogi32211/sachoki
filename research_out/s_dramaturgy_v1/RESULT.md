# S_DRAMATURGY_V1 — the order of ⭐ S situations around rises (descriptive, not sealed)

48 saved situations, lake 2004-26 1D. 355k rise starts (pivot low ±10 with ≥ 3 ATR up in 20 bars) and 377k fall starts; the starts are defined with the outcome (description only). Matched control: same day × price band × ATR quintile. Lift = rate at rise starts / rate at control.

## A · Map (description)
| phase | over-represented S (lift; fall-start lift) |
|---|---|
| prep −20..−6 | none: every S at 0.98-1.04, so a rise does not announce itself 2-4 weeks ahead in S language |
| pre-turn −5..−1 | S48 impulse ↓ at range low 1.44 (0.23) · S49 range low + breakdown 1.41 (0.33) · S19 CHoCH ↓ + protected low lost 1.27 · S44 spring@5 + BOS ↓ 1.24 |
| turn 0..+2 | S36 HV + spring 2.69 · S1 HV + CHoCH ↓ 2.24 · S35 spring + deep pullback 2.01 · S34 bear trap + spring 1.87 (0.53) · S43 spring 1.84 (51 % of rise starts vs 28 %) · S24 spring + breakdown 1.83 |
| rise +3..+10 | S20 EMA20 reclaim + LL 2.24 · S27 EMA50 reclaim + CHoCH ↑ 2.19 · S26 EMA50 reclaim + bear trap 2.04 · S42 spring + EMA50 reclaim 1.87 |
| late +11..+20 | S6 CHoCH ↑@5 + EMA20@10 2.18 (0.24) · S5 CHoCH ↑@5 + EMA50@5 1.98 · S32 · S41 · S7 · S37 (reclaims maturing) |
| absent at the turn | breakout family S15 0.18 · S41 0.21 · S4 0.35 · S40 0.35 · S14 0.40 |

Story: a fall into the range low or a breakdown → a spring / bear trap, often on high volume, at the low → EMA20 / EMA50 reclaim with CHoCH up → reclaims mature. Breakouts are absent at the turn.

Caveat: the turn and rise phases are partly mechanical. A pivot low that then rises 3 ATR must undercut and recover (a spring), and it must reclaim EMA20 / 50 on the way up. The map describes a rise; it does not forecast one.

Transitions (A onset in prep → B onset at the turn):
- The top pairs are "breakout / retest held (S14, S15, S4, S40) → bear trap + spring (S34)": lift ≈ 1.9-2.0, and 9-11× their rate before fall starts.
- Single-adjusted lift is 1.0-1.2, so the ORDER adds almost nothing beyond the two situations themselves.

## B · Check (2004-14 selection → 2015-21)
1 of 10 top transitions meets the bar: S27 → S34, +0.20 vs B-alone, +0.45 vs A-onset, 5/7 years. Its own level is still negative, though: check −0.23, 2022-26 −0.84. With 10 tries, 1 pass is about chance level. S10 → S36 is the worst (check −2.60, 0/7).

→ S situations describe the dramaturgy of a rise well. The transitions do not forecast it. This is consistent with the situation miner (2,993 sequences, nothing survives) and with the sequence-mining nulls.

## C · The 196 saved signals (S{n}-{k}), combos.py → RESULT_COMBOS.json, combos_table.csv
- **Phase map:** signals are more phase-specific than situations.
  - Turn: S19-6..9 (VR-PS-R2X + weekly RSI↓) at 2.2× at rise starts, 0.07-0.16× at fall starts.
  - Rise: the S17 family (RITA 4BR / BR breakout) at 2.2-2.5×.
  - Late: S6-1/2 (TMA↑ + HB15) at 2.4×. The S20/21/22 shape-mother family (📍🧱🏆) sits in the rise phase at 1.5-1.8×, and at 0.75-0.95× at the turn.
- **Returns cannot be checked out of sample.** 195 of 196 are built from atoms that exist only since 2021, which is the miner's own selection era. The one signal with 2004-20 history (S23-4) gives +0.26.
- **2021-23 vs 2024-26:**
  - The median market-excess Book60 falls from +5.85 to +2.72.
  - Rank ρ between the two windows is −0.14, so the ranking does not carry over.
  - Both windows were seen before saving, so neither is clean.
- **Verdict:** descriptive, untestable on history. Only a forward read, frozen now and measured on data after the freeze, can say whether they work.
