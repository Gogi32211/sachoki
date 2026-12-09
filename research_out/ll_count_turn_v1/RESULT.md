# LL_COUNT_TURN_V1 — after how many lower lows does the next low turn into a higher low? (descriptive, 2026-12-09)

**Verdict: below the pre-registered bar → memoryless by the rule.** After the 2nd lower low the chance that the next low is higher
rises by ~3 pp (54 → 57 %) and then stays flat. The sign is the same in every era, band and depth tercile and in 19 / 23 years,
but the size is 1.9-4.4 pp, under the 5 pp bar. It is not a depth effect: it holds inside each depth tercile (−2.8 / −3.9 / −4.1).

Data: Book21 20-year stitched 1D frame (2004-01-02 … 2026-10-28), the app's swing chips (same scan as lh_count_turn_v1, parity
60/60), LL run = lower lows in a row since the last HL (EQL neutral), states on liquid-500 rows (full eligible universe in
RESULT.json: LL1 53.9 → LL3+ 56.9, same picture). 3.57 M low-side events; 161 unresolved states dropped.

| B: after the m-th lower low in a row | LL1 | LL2 | LL3 | LL4 | LL5+ | LL1 − LL3+ |
|---|---|---|---|---|---|---|
| P(next non-equal low is an HL = HL1) | 54.4 % (67,795) | 56.8 % (30,997) | 57.8 % | 57.5 % | 57.2 % | **−3.2** |
| eras 2004-12 / 2013-21 / 2022-26 | 53.4 / 56.2 / 52.7 | 56.2 / 59.1 / 53.8 | — | — | — | −3.5 / −2.7 / −4.4 |
| bands < 21 / 21-89 / ≥ 89 | 54.6 / 54.5 / 54.0 | 58.2 / 57.1 / 55.8 | — | — | — | −1.9 / −3.8 / −2.9 |
| depth terciles (≤ 4.0 / 4.0-6.0 / > 6.0 ATR from the last HH) | 55.2 / 53.9 / 53.4 | 57.5 / 56.2 / 57.2 | — | — | — | −2.8 / −3.9 / −4.1 |
| above / below EMA200 | 56.5 / 51.3 | 59.0 / 55.1 | — | — | — | −5.7 / −4.7 (LL3+ 62.2 / 56.0) |

- **A — how many lower lows came before the HL1:** 1 LL 54.2 % · 2 LL 26.0 % · 3 LL 11.4 % · 4 LL 4.9 % · 5+ 3.6 % (n 69,257). The fall
  is ~half per step (a near-constant hazard).
- Median depth from the last HH grows with the run: LL1 4.1 ATR · LL2 5.5 · LL3 6.6 · LL4 7.3 · LL5+ 8.0.
- The HL, when it comes, is confirmed a median 9 bars after the LL.
- **C — HL1 → HL2:** 54.3 % overall, by the preceding run 53.8 % (m = 1) … 55.3 % (m = 4) — flat.
- Context: above EMA200 every step is ~5 pp more likely to turn than below (LL1 56.5 vs 51.3 %).

No returns measured; nothing changes in the app. Companion: research_out/lh_count_turn_v1 (lower highs: NULL, mechanical).
