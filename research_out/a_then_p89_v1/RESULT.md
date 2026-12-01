# A_THEN_P89_V1 — DESCRIPTIVE (not a verdict), 2018-01 … 2026-11

From the user's AMD 2026 case (A 25/22 on 03-30/31 → P89 04-01/02 → 455 by 05-08). Event = P89 (open < EMA89 < close) with max A ≥ 20
over the 5 bars before. Entry next open. Cell-matched (day × band × ATR q). A exists from 2018; A points were built on 2004-21 and
validated on 2022-26, and the pattern was picked on AMD 2026 → nothing here is out-of-sample.

| liquid-500 (K5, A ≥ 20) | n | h20 raw mean / median / up % | h20 excess | Book raw mean / median / win % | Book M2 | years + |
|---|---|---|---|---|---|---|
| EVENT A≥20 → P89 | 14,904 | +0.66 / +0.54 / 52.6 | +0.12 vs all | +1.33 / −0.37 / 49.2 | +0.11 | 4/9 |
| C1 P89 without high A | 12,538 | +0.25 / +0.42 / 51.9 | −0.44 vs all | +0.96 / −1.67 / 46.2 | −0.15 | 5/9 |
| C2 high A, no P89 | 432,222 | +1.22 / +1.03 / 54.8 | +0.39 vs all | +1.79 / −0.16 / 49.6 | +0.30 | 5/9 |
| EVENT vs C1 (does A help P89?) | | | **+0.47** | | +0.23 | 5/9 |
| EVENT vs C2 (does P89 help A?) | | | **−0.03** | | −0.05 | 4/9 |

Full universe: EVENT vs C1 h20 +0.72, Book +0.76 (bound +0.49, 8/9 yrs); EVENT vs C2 +0.11 / +0.15 (bound −0.11);
C1 P89 without A: Book M2 −0.39, 2/9 years, median Book −4.5 %.

Reading
- P89 adds nothing to a high A (EVENT vs C2 ≈ 0 in both universes). Waiting for P89 after a high A only shrinks the sample.
- A is what rescues P89: a P89 with no high A in the 5 bars before is a below-market bar (full universe 2/9 years positive).
- Medians of the Book trade are negative and win % ≈ 46-49 → the mean comes from the tail (AMD-type runs).
- liquid-500 years: 2018 −1.4, 2020 −1.8, 2025 −0.5, 2026 −0.9 (2021-24 carry it). Threshold 20/25/30 and K 3/5/10 move it ±0.2.
- AMD: all four P89 bars in Feb-Apr 2026 had A ≥ 25 in the 5 bars before; h20 −5.5 / −4.4 (02-09, 02-24) and +74 / +64 (04-01/02);
  the Book exit (wide trail) held even the Feb ones to +95 / +108 %.

## Win / loss without the Book exit (user 2026-12-01: "bookit nu shevafasebt") — run_winloss.py → WINLOSS.json
Entry next open, exit close t+5/10/20. win % = return > 0; beat % = return > same-day market mean; PF = sum wins / sum losses.

| h20 | liquid-500 win % · PF · mean | big win / big loss (±10 %) | full universe win % · PF · mean | beat market, years < 50 % (full) |
|---|---|---|---|---|
| EVENT A≥20 → P89 | 52.6 · 1.19 · +0.66 | 13.8 / 11.8 | 52.0 · 1.15 · +0.60 | 3/9 |
| P89 without high A | 51.9 · 1.06 · +0.25 | 14.4 / 14.9 | **48.6 · 0.93 · −0.38** | **9/9** |
| high A, no P89 | **54.8 · 1.34 · +1.22** | 16.2 / 12.0 | 53.1 · 1.20 · +0.85 | 3/9 |
| all bars | 53.2 · 1.20 · +0.75 | 14.7 / 12.7 | 50.9 · 1.06 · +0.27 | — |

h5 / h10 the same order (liquid EVENT PF 1.00 / 1.06; full P89-without-A PF 0.93 / 0.94).
Reading: on liquid-500 the A→P89 event is no better than an average liquid bar and worse than high A without P89; the one
consistent pattern is P89 WITHOUT a high A in the 5 bars before — below the same-day market in 9/9 years (full universe).
