# POSTRUN_V1 — the CAR / MXL / SNDK hypotheses on all Edge fires (2026-10-24)

Spec sealed `0b6def2bfdfdcd32`, k = 3, CI level 98.33 %. **Research only: nothing goes into the Brain** (user).
- **Sample:** 612,316 Edge fire-days, of which 145,850 are momentum fires (PAR / P55 / G3²).
- **Exit and control:** book exit against the ATR-matched control.
- **Windows:** MINE 2021-10..2023-12 / VERIFY 2024-01..2026-07.

| hypothesis (registered side) | MINE | VERIFY (98.33 % CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|
| H1 first impulse: momentum fire + 🏆 RS newly on + LSG ≥ 90 (> other momentum fires) | +3.41 | +1.77 [−0.52, +4.21] | +0.59 / +2.44 / +3.27 | FAIL (CI spans 0) |
| H2 post-peak: fire ≤ 40 sessions after ext ≥ 6, price ≥ 30 % off that high (< other fires) | −2.77 | **−3.25 [−6.47, −0.30]** | −9.15 / −2.58 / +0.20 | **PASS** |
| H3 ride: no 60-bar timer, exit when ext < 0 or RS off (> book) | +0.02 | **−1.31 [−1.86, −0.77]** | −1.61 / −0.52 / −1.96 | FAIL (worse) |

## Reading
- **H1 is a lottery ticket.** Compared with the other momentum fires (VERIFY):
  - +50 % trades: **5.0 %** vs 2.4 %;
  - +100 % trades: **1.16 %** vs 0.38 %, three times as often;
  - **median −7.6 %** vs −0.4 %.

  The tail is fatter and the typical trade is worse. The mean is positive in all three years, but not significant after Bonferroni.
  - **Caveat:** LSG was trained on 2021-23, so the MINE +3.41 is in-sample.
  - **Takeaway:** the SNDK / CAR / MXL launches did come from this state, but most of the states like it fail.
- **H2 holds.** Buying a dip within 8 weeks of a parabolic peak (CAR, MXL after their tops) loses:
  - raw median **−15.2 %** (the stop), win rate 28 %, against −0.4 % / 49 % for other fires;
  - rare: 1,016 VERIFY fires (0.3 %);
  - 2026 is +0.2, so the effect is not universal.

  It is a veto candidate. It is **not** wired into the Brain (user: "vetod arsad ar chasva jer").
- **H3: riding winners by "stay while extended and RS holds" is worse than the book.**
  - The median ride lasts 18 bars and stops out on the first dip below EMA50.
  - The share of +100 % trades does not change (0.46 → 0.50 %).
  - Same lesson as CURVE_V1 C: rule-based early exits cost; the ATR×12 trail with the 60-bar timer stays.

## Status
Registry entries (research status): `watch_post_parabolic_peak` (H2), `null_first_impulse_selector` (H1), `null_ride_exit` (H3). No gate, no display.
