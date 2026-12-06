# STRUCTURE_CONFLUENCE_DESC — descriptive count, NOT a verdict

Studio 1D bars 2021-05 → 2026-12, tickers with median $vol ≥ $5M, events only when close ≥ $5 and $vol ≥ $5M on the bar. Detectors = exactly the Superchart 🧩 Struct layer (bases / triangles / LuxAlgo-style ╲ lines, ai_journal/structure.py). These years are the detectors' own era (in-sample), outcomes are fixed 20-bar returns, nothing was sealed — any difference below is a lead for a sealed 20-year test, not an edge.

> ⚠️ **INVALID AS AN OUTCOME READ (2026-12-06, same day):** the ▭ / △ breaks below come from the Bases / Triangles tabs, which
> pick their historical exits with HINDSIGHT — a breakout that failed and came back into the base is merged into it, so only
> breakouts that kept going carry an exit label. Magnitude audit (converge.py → converge.out, 150 liquid tickers): tab ▭ up
> +8.3 % raw 20 d (81 % win) vs the causal STRUCT v2 exit +1.6 % (53 %); tab ▭ down −5.0 % (32 %) vs causal +2.2 % (56 %).
> The co-occurrence shares (how often a ╲ break precedes a box exit, lag 3/8/14 bars) are about timing and stay readable;
> every return column is an artefact. The structure layer now uses the causal v2 (backend/ai_journal/structure.py).

## ⬆ up breaks

Box exits 9,168 · triangle breaks 6,923 · ╲ line breaks 47,496.

| a same-direction … broke within N bars before the box exit (incl. the same bar) | 0 | 3 | 5 | 10 | 20 |
|---|---|---|---|---|---|
| ╲ line | 9 % | 20 % | 27 % | 43 % | 70 % |
| △ triangle | 4 % | 7 % | 8 % | 10 % | 14 % |
| (╲ before a triangle break) | 16 % | 27 % | 32 % | 43 % | 58 % |

Bars from the ╲ break to the box exit (when within 20): quartiles 3 / **8** / 14.
The other way: only **8.1 %** of ╲ line breaks are followed by a box exit within 10 bars.

Next 20 bars after the break bar (entry next open), window 10:

| group | events | days | raw 20 d mean / median % | win | excess vs same-day market mean / median | excess, day-clustered |
|---|---|---|---|---|---|---|
| ▭ alone | 4,800 | 1,049 | +6.42 / +4.96 | 75 % | +5.65 / +4.13 | +6.00 |
| ▭ + ╲ | 3,465 | 950 | +7.85 / +5.86 | 78 % | +7.00 / +4.95 | +6.92 |
| ▭ + △ | 429 | 296 | +10.66 / +6.36 | 77 % | +9.76 / +5.59 | +8.89 |
| ▭ + △ + ╲ | 474 | 320 | +10.22 / +7.69 | 79 % | +9.32 / +6.29 | +9.39 |
| ▭ all box exits | 9,168 | 1,191 | +7.36 / +5.48 | 76 % | +6.54 / +4.62 | +6.76 |
| ╲ alone (every line break) | 47,496 | 1,329 | +0.69 / +0.37 | 52 % | +0.49 / +0.11 | +0.45 |
| △ all triangle breaks | 6,923 | 1,166 | +2.61 / +1.95 | 57 % | +2.43 / +1.64 | +1.90 |

By year, box exits with vs without the line (excess mean, n):

| year | with ╲ | without |
|---|---|---|
| 2021 | 8.22 (245) | 6.25 (318) |
| 2022 | 7.73 (321) | 6.95 (452) |
| 2023 | 5.1 (725) | 4.6 (1071) |
| 2024 | 6.42 (1020) | 4.77 (1230) |
| 2025 | 7.99 (756) | 5.75 (952) |
| 2026 | 9.21 (795) | 8.47 (1083) |

## ⬇ down breaks

Box exits 7,590 · triangle breaks 7,366 · ╱ line breaks 47,930.

| a same-direction … broke within N bars before the box exit (incl. the same bar) | 0 | 3 | 5 | 10 | 20 |
|---|---|---|---|---|---|
| ╱ line | 10 % | 21 % | 28 % | 44 % | 69 % |
| △ triangle | 4 % | 6 % | 7 % | 9 % | 13 % |
| (╱ before a triangle break) | 17 % | 28 % | 33 % | 43 % | 58 % |

Bars from the ╱ break to the box exit (when within 20): quartiles 2 / **7** / 13.
The other way: only **6.9 %** of ╱ line breaks are followed by a box exit within 10 bars.

Next 20 bars after the break bar (entry next open), window 10:

| group | events | days | raw 20 d mean / median % | win | excess vs same-day market mean / median | excess, day-clustered |
|---|---|---|---|---|---|---|
| ▭ alone | 3,945 | 975 | -5.58 / -5.25 | 29 % | -5.00 / -4.53 | -5.11 |
| ▭ + ╱ | 2,959 | 839 | -6.02 / -6.02 | 28 % | -5.41 / -5.14 | -5.70 |
| ▭ + △ | 326 | 225 | -8.18 / -7.67 | 25 % | -7.20 / -5.68 | -7.45 |
| ▭ + △ + ╱ | 360 | 241 | -8.19 / -7.30 | 24 % | -7.61 / -6.58 | -7.43 |
| ▭ all box exits | 7,590 | 1,132 | -5.99 / -5.71 | 28 % | -5.38 / -4.85 | -5.32 |
| ╱ alone (every line break) | 47,930 | 1,333 | +0.81 / +0.21 | 51 % | +0.40 / -0.00 | +0.20 |
| △ all triangle breaks | 7,366 | 1,117 | -0.51 / -1.17 | 46 % | -0.54 / -0.87 | -0.97 |

By year, box exits with vs without the line (excess mean, n):

| year | with ╱ | without |
|---|---|---|
| 2021 | -4.9 (211) | -5.78 (251) |
| 2022 | -4.45 (845) | -4.29 (1118) |
| 2023 | -7.16 (463) | -4.59 (649) |
| 2024 | -3.87 (461) | -6.13 (541) |
| 2025 | -5.46 (614) | -4.53 (821) |
| 2026 | -7.85 (642) | -6.76 (753) |
