# SEQ14_ZT1011_V1 — RESULT · 0/3 (first test passed on H3 only; all NULL)

Sealed 858e513; one run (run.py).
- Stitched DB: 23.3 M rows, 11,664 tickers.
- Stage A on 13.85 M liquid full windows; Stage B on 13.0 M Book2-eligible joined rows (shape-ok 93 %).

**Stage A — what 14-bar windows look like** (liquid, 2004-26):

| feature | distribution |
|---|---|
| n4 (bars of the four codes) | 0: 40 % · 1: 37 % · 2: 17 % · 3: 4.9 % · ≥ 4: 1.3 % |
| rep (one code repeated) | ≥ 2: 10 % · ≥ 3: 1.1 % |
| sw (Z ↔ T switches) | 0: 89.5 % · 1: 9.4 % · 2: 1.0 % · ≥ 3: 0.06 % |

- Stable across eras: H1 share 1.35 / 1.25 / 1.46 %; H2 1.13 / 1.11 / 1.11 %.
- Density rises with RSI (n4 ≥ 4: 0.9 % at RSI < 30 → 1.6 % at ≥ 70).
- The top orderings (windows with n4 ≥ 3, n = 868 k) are almost all Z-side runs: Z10 Z11 Z11 3.9 %, Z11 Z11 Z11 3.7 %, Z10 Z11 Z10 3.5 % …, then T10 T10 T10 2.6 %.
- T11 does not appear in the top 20 (rare: 0.66 % of bars).
- Mixed orders such as Z10 Z11 T10 (2.4 %) and T10 Z10 Z11 (2.4 %) exist, but true alternation (≥ 3 switches) is very rare.

**Stage B — what follows** (x = A2 minus the same-window, same-RSI-zone control with n4 ≤ 1).
- First test (MINE): H1 −0.03, H2 −0.11, H3 −0.51 → passed on H3 only, so no STOP.

| test | n (M∪V) | mean x | MINE / VERIFY / HOLDOUT | block bound | years | verdict |
|---|---|---|---|---|---|---|
| H1 density n4 ≥ 4 | 23,313 | −0.04 | −0.03 / −0.06 / +0.15 | +0.22 | 11/18 | NULL |
| H2 repetition rep ≥ 3 | 18,306 | −0.14 | −0.11 / −0.16 / −0.46 | +0.19 | 12/18 | NULL |
| H3 alternation sw ≥ 3 | 1,748 | −0.45 | −0.51 / −0.40 / −0.01 | +0.28 | 13/18 | NULL |

**Descriptive.**
- **Turns.** Control windows are followed by a 3-3 pivot (low or high) within 5 bars 77 % / 76 % / 76 % of the time (MINE / VERIFY / HOLDOUT); the events 73-77 %. Low vs high is ≈ 48 / 48 % for both.
  - No density, repetition or alternation pattern changes what follows.
- **Path.** MFE20 / MAE20 for events ≈ +7.3…8.0 / −6.4…−7.5 vs control +8.5 / −8.3. Event windows are slightly *calmer* afterwards; the endpoints are ≈ the same.
- **Breakdowns, H3** (n small, post-hoc): ≥ 70 RSI −2.8 (n 124), $8-21 −1.74 (n 463), W volume +1.47 (n 263).
  - H1 VB volume −1.34 (n 377).
  - Single-cell flags only; not findings.
- **L present** is uninformative: almost every bar carries an L code.

**Reading.**
- Repetition or alternation of Z11 / Z10 / T10 / T11 in a 14-bar window does not change what happens next: neither the payoff nor the chance or direction of a turn.
- The most "structured" case (≥ 3 Z ↔ T switches) leans slightly negative on 2004-21 but is rare, not significant, and 0 on 2022-26.
- This is consistent with the five earlier sequence nulls: these codes are candle geometry, and their arrangement carries no forward information.
