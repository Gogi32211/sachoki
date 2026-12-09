# HH_COUNT_TURN_V1 — after how many higher highs does the next high turn into a lower high? (descriptive, 2026-12-09)

**Verdict: memoryless.** After every higher high the next high is lower 47-49 % of the time, whatever the run length
(HH1 47.3 % → HH3+ 48.6 %, −1.3 pp; eras −0.6 / −2.0 / −1.6, bands +0.1 / −1.4 / −1.7, height terciles −1.9 / −4.0 / −1.7).
Far below the 5 pp bar; the count of higher highs does not announce the top.

Data: Book21 20-year stitched 1D frame (2004-01-02 … 2026-10-28), the app's swing chips (same scan as ll_count_turn_v1), HH run =
higher highs in a row since the last LH (EQH neutral), states on liquid-500 rows (full eligible universe: HH1 48.9 → HH3+ 49.6,
same picture). 3.40 M high-side events; 316 unresolved states dropped.

| after the m-th higher high in a row | HH1 | HH2 | HH3 | HH4 | HH5+ | HH1 − HH3+ |
|---|---|---|---|---|---|---|
| P(next non-equal high is an LH = LH1) | 47.3 % (66,827) | 48.2 % (36,489) | 48.3 % | 48.5 % | 49.2 % | **−1.3** |
| above / below EMA200 | 44.4 / 52.0 | 46.1 / 53.6 | — | — | — | (HH3+ 47.4 / 56.3) |
| median height from the last LL | 4.6 ATR | 6.1 | 7.3 | 8.1 | 8.8 | |

- **A — how many higher highs came before the LH1:** 1 HH 45.5 % · 2 HH 25.1 % · 3 HH 13.5 % · 4 HH 7.4 % · 5+ 8.4 % (n 67,433) —
  near-constant hazard, slightly fatter tail (long up-runs).
- The LH, when it comes, is confirmed a median 9 bars after the HH.
- **C — LH1 → LH2:** 46.8 % overall, 45.7-47.7 % for every preceding run — flat.
- The asymmetry with the lows (ll_count_turn_v1): after an LL the next low is HIGHER 54-58 %; after an HH the next high is HIGHER
  51-53 %. Both sides lean up (the market's drift), and below EMA200 the high side turns down more (52-56 %).

No returns measured; nothing changes in the app.
