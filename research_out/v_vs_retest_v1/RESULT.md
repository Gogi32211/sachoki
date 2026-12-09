# V_VS_RETEST_V1 — after a deep low, at the first HL1: V, retest or fail? (descriptive, 2026-12-09)

**Verdict: NULL — no feature known at the HL1 tells V from retest beyond distance arithmetic.** When a deep-low bottom holds it is
usually a V (77 % of successes), but almost half of the first HL1s fail. The one feature that passed the pre-registered bar
(HL1 height above the low) is mechanical: the actual failure rate tracks a driftless random-walk baseline built from the same
distances. Market-wide sell-offs come with more V and fewer failures, but not in every era and from few crisis episodes — WATCH.

Data: Book21 20-year stitched 1D frame (2004-01-02 … 2026-10-28), app swing chips (3-3, known on pivot + 3). Deep low = typed LL,
lowest low of 120 bars, ≤ 75 % of the 250-bar high; event = the HL1 that directly follows it, at its confirmation bar.
Target T = max(last pivot high before the low, low + 4 ATR); zone = low + 1 ATR; 120 bars. (A first run with T = the bare last
pivot high was already broken before the HL1 in 36 % of events — replaced before any feature result was looked at.)

| liquid-500, 8,652 events (+3,035 broke out before the HL1 confirmed) | V | RETEST | FAIL | none | P(V \| success) |
|---|---|---|---|---|---|
| all | 35.6 % | 10.9 % | 48.0 % | 5.6 % | **76.6 %** |
| eras 2004-12 / 2013-21 / 2022-26 | 32.7 / 37.3 / 37.5 | 11.1 / 9.7 / 12.0 | 51.5 / 44.7 / 47.1 | | 74.6 / 79.4 / 75.8 |
| bands < 21 / 21-89 / ≥ 89 | 34.5 / 34.5 / 38.7 | 11.1 / 10.8 / 10.8 | 47.9 / 48.9 / 46.0 | | 75.7 / 76.2 / 78.2 |

Median bars from the HL1 to the resolution: V 10 · RETEST 26 · FAIL 12. Full eligible universe (48,633 events): V 32.7 / RETEST 11.4
/ FAIL 50.7 %, P(V | success) 74.2 % — same picture.

| feature (known at the HL1), terciles | P(V \| success) T1 → T3 | P(FAIL) T1 → T3 | separates? |
|---|---|---|---|
| depth below EMA200 at the low | 76.0 → 76.9 | 50.5 → 46.7 | no |
| lower lows in a row ending in the low | 76.3 → 76.2 | 48.6 → 47.4 | no |
| 60-bar drop into the low | 76.9 → 76.3 | 49.2 → 46.8 | no |
| volume climax at the low | 74.9 → 76.7 | 46.7 → 51.2 | no |
| **HL1 height above the low (ATR)** | **58.8 → 88.9** (+30, all eras/bands) | **62.4 → 32.4** | passes the rule — **mechanical** (below) |
| market drawdown that day (median stock vs its 250-bar high) | 82.8 → 72.3 (−10.5; eras −2.5 / −20.2 / −10.6) | **37.2** → 51.1 | no (2004-12 −2.5) — WATCH |

**Distance control (control_distance.py, added before reporting):** driftless random walk from the HL1-confirmation close,
P0(fail) = (T − close) / (T − low). HL1-height T1 / T2 / T3: actual FAIL 64.3 / 51.9 / 35.4 % vs baseline 67.4 / 56.8 / 41.3 %
(ratio 0.95 / 0.91 / 0.86). A high HL1 only means price is already far from the low and close to the target.

No returns measured; nothing changes in the app. Market-wide sell-off as a "deep lows hold more often" conditioner would need its
own sealed test with episode-clustered statistics (2008-09, 2020, 2022, 2025 dominate the top tercile).
