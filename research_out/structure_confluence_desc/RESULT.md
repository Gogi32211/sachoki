# STRUCTURE_CONFLUENCE_DESC v2 — descriptive count, NOT a verdict

Studio 1D bars 2021-05 → 2026-12, tickers with median $vol ≥ $5M, events only when close ≥ $5 and $vol ≥ $5M on the bar. Detectors = the causal STRUCT v2 the Superchart 🧩 layer and the TradingView twin draw (ai_journal/structure.py: box_causal, tri_causal at 8 touches, LuxAlgo-style ╲ lines; box exits have a 20-bar same-direction cooldown). Every break is the one visible on that day — failed breakouts included. These years are the detectors' own era (in-sample), outcomes are fixed 20-bar returns from the next open, nothing was sealed — any difference below is a lead for a sealed 20-year test, not an edge.

v1 of this count (RESULT_v1_hindsight.md) used the Bases / Triangles tabs' hindsight-selected exits; its return columns (+7.4 % after an up box exit) were an artefact and are superseded by this file.

## ⬆ up breaks

Box exits 21,923 · triangle breaks 25,833 · ╲ line breaks 47,496.

| a same-direction … broke within N bars before (incl. the same bar) | 0 | 3 | 5 | 10 | 20 |
|---|---|---|---|---|---|
| ╲ line before a box exit | **9 %** | **27 %** | **37 %** | **56 %** | **80 %** |
| ⋯ chance: random bar of the same tickers | 2 % | 7 % | 10 % | 19 % | 36 % |
| △ triangle before a box exit | **10 %** | **19 %** | **22 %** | **27 %** | **32 %** |
| ⋯ chance: random bar of the same tickers | 1 % | 4 % | 6 % | 10 % | 17 % |
| ╲ line before a triangle break | **14 %** | **24 %** | **29 %** | **40 %** | **56 %** |
| ⋯ chance: random bar of the same tickers | 2 % | 7 % | 10 % | 19 % | 36 % |
| ▭ box exit before a triangle break | **9 %** | **11 %** | **12 %** | **15 %** | **20 %** |
| ⋯ chance: random bar of the same tickers | 1 % | 3 % | 5 % | 9 % | 16 % |

Bars from the ╲ break to the box exit (when within 20): quartiles 2 / **6** / 12.
The other way: only **25.8 %** of ╲ line breaks are followed by a box exit within 10 bars.

Next 20 bars after the break bar (entry next open), window 10, all liquid events:

| group | events | days | raw 20 d mean / median % | win | excess vs same-day market mean / median | excess, day-clustered |
|---|---|---|---|---|---|---|
| ▭ alone | 6,901 | 1,162 | +0.13 / -0.43 | 48 % | +0.43 / +0.07 | +0.27 |
| ▭ + ╲ | 9,195 | 1,195 | +0.52 / +0.15 | 51 % | +0.73 / +0.14 | +0.55 |
| ▭ + △ | 2,685 | 843 | -0.41 / -0.81 | 46 % | +0.13 / -0.06 | +0.12 |
| ▭ + △ + ╲ | 3,142 | 883 | +0.34 / +0.26 | 51 % | +0.42 / +0.34 | +0.24 |
| ▭ all box exits | 21,923 | 1,280 | +0.26 / -0.11 | 49 % | +0.52 / +0.11 | +0.32 |
| ╲ every line break | 47,496 | 1,329 | +0.69 / +0.37 | 52 % | +0.49 / +0.11 | +0.45 |
| △ all triangle breaks | 25,833 | 1,228 | +0.64 / +0.13 | 51 % | +0.53 / +0.10 | +0.30 |

Same, point-in-time top-500 $vol names only:

| group | events | days | raw 20 d mean / median % | win | excess vs same-day market mean / median | excess, day-clustered |
|---|---|---|---|---|---|---|
| ▭ all box exits | 5,552 | 1,128 | +0.42 / +0.14 | 51 % | +0.69 / +0.43 | +0.52 |
| ▭ + ╲ | 3,143 | 968 | +0.58 / +0.48 | 52 % | +0.72 / +0.38 | +0.40 |
| ▭ without ╲ | 2,409 | 890 | +0.22 / -0.30 | 49 % | +0.67 / +0.48 | +0.58 |
| ╲ every line break | 11,361 | 1,255 | +0.66 / +0.55 | 53 % | +0.44 / +0.16 | +0.24 |
| △ all triangle breaks | 5,620 | 1,078 | +0.60 / +0.39 | 52 % | +0.48 / +0.15 | +0.27 |

Does the companion break change the box exit's next 20 days? (Δ = with − without, excess %; ATR-matched = inside the same-day ATR% quintile)

| contrast (box exits) | n with / without | Δ excess mean | Δ median | Δ ATR-matched | Δ <21 | Δ 21-89 | Δ ≥89 | years with > without |
|---|---|---|---|---|---|---|---|---|
| ╲ within 10 bars | 12,213 / 9,480 | +0.31 | +0.15 | +0.28 | +0.79 | +0.37 | -0.09 | 4/6 |
| △ within 10 bars | 5,757 / 15,936 | -0.31 | -0.00 | -0.30 | -0.84 | -0.25 | -0.09 | 1/6 |
| ╲ within 10 bars, top-500 | 3,117 / 2,389 | +0.05 | -0.10 | -0.10 | +1.05 | +0.01 | -0.05 | 4/6 |

By year, box exits with vs without the ╲ line (excess mean, n):

| year | with ╲ | without |
|---|---|---|
| 2021 | +1.09 (953) | +0.62 (801) |
| 2022 | +0.42 (1719) | +0.50 (1420) |
| 2023 | +0.38 (2265) | -0.08 (1941) |
| 2024 | +1.17 (2555) | +0.13 (1750) |
| 2025 | +0.33 (2324) | +0.22 (1705) |
| 2026 | +0.65 (2397) | +0.85 (1863) |

## ⬇ down breaks

Box exits 20,444 · triangle breaks 23,465 · ╱ line breaks 47,930.

| a same-direction … broke within N bars before (incl. the same bar) | 0 | 3 | 5 | 10 | 20 |
|---|---|---|---|---|---|
| ╱ line before a box exit | **10 %** | **30 %** | **40 %** | **58 %** | **80 %** |
| ⋯ chance: random bar of the same tickers | 2 % | 7 % | 11 % | 20 % | 37 % |
| △ triangle before a box exit | **10 %** | **19 %** | **22 %** | **26 %** | **31 %** |
| ⋯ chance: random bar of the same tickers | 1 % | 4 % | 5 % | 9 % | 16 % |
| ╱ line before a triangle break | **15 %** | **26 %** | **31 %** | **42 %** | **58 %** |
| ⋯ chance: random bar of the same tickers | 2 % | 7 % | 11 % | 19 % | 36 % |
| ▭ box exit before a triangle break | **9 %** | **12 %** | **12 %** | **15 %** | **20 %** |
| ⋯ chance: random bar of the same tickers | 1 % | 3 % | 4 % | 8 % | 16 % |

Bars from the ╱ break to the box exit (when within 20): quartiles 2 / **6** / 11.
The other way: only **25.2 %** of ╱ line breaks are followed by a box exit within 10 bars.

Next 20 bars after the break bar (entry next open), window 10, all liquid events:

| group | events | days | raw 20 d mean / median % | win | excess vs same-day market mean / median | excess, day-clustered |
|---|---|---|---|---|---|---|
| ▭ alone | 6,082 | 1,060 | +1.54 / +0.93 | 54 % | +0.65 / +0.27 | +0.33 |
| ▭ + ╱ | 9,008 | 1,125 | +1.30 / +0.99 | 54 % | +0.37 / +0.12 | +0.13 |
| ▭ + △ | 2,442 | 736 | +1.50 / +0.91 | 53 % | +0.62 / +0.08 | +0.60 |
| ▭ + △ + ╱ | 2,912 | 791 | +1.87 / +1.05 | 55 % | +0.87 / +0.28 | +0.84 |
| ▭ all box exits | 20,444 | 1,263 | +1.48 / +0.98 | 54 % | +0.55 / +0.19 | +0.18 |
| ╱ every line break | 47,930 | 1,333 | +0.81 / +0.21 | 51 % | +0.40 / -0.00 | +0.20 |
| △ all triangle breaks | 23,465 | 1,203 | +1.03 / +0.40 | 52 % | +0.58 / +0.14 | +0.47 |

Same, point-in-time top-500 $vol names only:

| group | events | days | raw 20 d mean / median % | win | excess vs same-day market mean / median | excess, day-clustered |
|---|---|---|---|---|---|---|
| ▭ all box exits | 4,739 | 949 | +1.43 / +0.99 | 55 % | +0.43 / +0.36 | +0.32 |
| ▭ + ╱ | 2,806 | 784 | +1.15 / +0.93 | 54 % | +0.29 / +0.36 | +0.30 |
| ▭ without ╱ | 1,933 | 683 | +1.84 / +1.12 | 56 % | +0.62 / +0.36 | +0.21 |
| ╱ every line break | 10,692 | 1,231 | +0.83 / +0.28 | 51 % | +0.47 / +0.12 | +0.06 |
| △ all triangle breaks | 5,152 | 1,005 | +0.98 / +0.37 | 52 % | +0.51 / +0.32 | +0.14 |

Does the companion break change the box exit's next 20 days? (Δ = with − without, excess %; ATR-matched = inside the same-day ATR% quintile)

| contrast (box exits) | n with / without | Δ excess mean | Δ median | Δ ATR-matched | Δ <21 | Δ 21-89 | Δ ≥89 | years with > without |
|---|---|---|---|---|---|---|---|---|
| ╱ within 10 bars | 11,705 / 8,373 | -0.15 | -0.04 | -0.17 | -0.19 | +0.04 | -0.45 | 3/6 |
| △ within 10 bars | 5,243 / 14,835 | +0.27 | -0.02 | +0.29 | +0.55 | +0.35 | -0.10 | 5/6 |
| ╱ within 10 bars, top-500 | 2,774 / 1,903 | -0.33 | +0.01 | -0.38 | +0.30 | +0.53 | -0.97 | 2/6 |

By year, box exits with vs without the ╱ line (excess mean, n):

| year | with ╱ | without |
|---|---|---|
| 2021 | +1.72 (972) | +1.27 (600) |
| 2022 | +0.60 (2875) | +0.55 (1814) |
| 2023 | +0.11 (1647) | +0.70 (1417) |
| 2024 | +0.70 (1911) | -0.01 (1212) |
| 2025 | +0.39 (2208) | +0.62 (1595) |
| 2026 | -0.03 (2092) | +0.95 (1735) |

## Reading (2026-12-06, written after the numbers above; descriptive, in-sample)

- **The co-occurrence is real.** A same-direction ╲ line broke within 10 bars before 56 % of ▭ up exits, against 19 % on a
  random bar of the same tickers (≈ 3×); △ 27 % vs 10 %. Median lag ╲ → ▭ = 6 bars. The other way round it is weak: only 26 %
  of ╲ breaks are followed by a ▭ exit within 10 bars, so a line break alone does not announce a base exit.
- **No outcome difference worth a test.** ▭ up exit: next 20 d +0.52 excess (median +0.11, win 49 %). With a ╲ before it
  +0.31 more (ATR-matched +0.28, 4/6 years), but **+0.05 on the point-in-time top-500** and −0.09 at ≥ $89 — the gap lives in
  < $21 names. △ alongside is −0.31 (1/6 years). Every group sits within ±1 pp of the market.
- **▭ down exits are followed by a rise** (+1.48 raw, +0.55 excess, win 54 %): with failed breakdowns counted, a break below a
  causal base is not a short. Same family as the 20-year breakout nulls (TRIANGLE_V1, SHELF_BREAK_V1).
- v1 (RESULT_v1_hindsight.md: ▭ up +7.4 %, win 76 %) was the hindsight selection of the tabs; v2 marks are what the app's
  🧩 STRUCT row / Ultra filters and the TradingView twin show. Display layer only; nothing goes to the Brain.
