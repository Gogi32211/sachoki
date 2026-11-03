# EDGE_PROBABLE_HL_V1 — sealed 2026-11-04 (Protocol v2.1)

User: we know the last 4 bars and which sequences tend to become an HL — when an Edge fires on a probable HL, buy right away.

- **CANDIDATE_HL at t** (real time): low[t] ≤ lows of t-3..t-1 AND > the last CONFIRMED pivot low.
- **P_HL(key):** learned ONLY on 2004-08 — per 3-bar TZ+L key, share of candidate-HL bars that became an HL pivot (shrunk, w = 50).
- **x** = A2 − the same setup's yearly mean A2 (within setup), per ticker-day.

| Test | Events | Side |
|---|---|---|
| H1 | Edge fires at a candidate HL | + |
| H2 | … with P_HL in the top tercile | + |
| H3 | … with P_HL in the bottom tercile | − |

FIT 2004-08 · MINE 2009-12 (first test: booster < +0.25 / veto > −0.25 → STOP) · VERIFY 2013-21 decides
(≥ ±0.5, block bound beyond 0, ≥ 6/9 years, ≥ 200 days, ≥ 100 tickers). k = 3, α = 0.05/3.
