# TURN_FINE_V1 — do 1m / 5m cells add to the 15m turn signal? (S&P 500) · 2026-10-12 · spec `e2728d350128b2b5`

**Data.**
- The Massive 1m store (read-only; frozen programme artifacts untouched): 503 current S&P 500 securities, 615,228 ticker-days, 2021-08..2026-08.
- Quality gate: first minute present and ≥ 95 % minute coverage → 67.5 % of days pass.
- 15m cells rebuilt from 1m equal the app's 15m exactly (AAPL check). The two feeds are the same.
- The official closing cross is in no minute bar (≈ 20 % of daily volume). The H4 "auction" idea was therefore restated, before any outcome, as first/last-minute share.

**Design.**
- 1m / 5m zone thresholds are frequency-matched to 15m on MINE.
- Cell models: K=200, MINE fit 2021-08..2023-12.
- k=4 Bonferroni; VERIFY 2024..2026-08 read once.
- Rows: 403,278, 497 tickers; VERIFY 215,265 rows, base 20.1 %.

| | dBrier ×1e-4 | CI (98.75 %) | 2024 / 25 / 26 | $21-89 | top decile | cal err | verdict |
|---|---:|---|---|---:|---:|---:|---|
| reference 🔄15m vs location | 8.07 | 6.14..10.14 | 9.7 / 8.1 / 6.0 | 7.17 | 47.2 % | 1.90 | — |
| **H1 🔄1m** vs location | 4.66 | 3.28..6.07 | 5.3 / 5.6 / 2.5 | 4.07 | 46.8 % | 1.56 | PASS (weaker than 15m) |
| **H2 🔄5m** vs location | 7.56 | 5.64..9.58 | 9.4 / 7.5 / 5.3 | 6.99 | 47.0 % | 1.45 | PASS (≈ 15m) |
| **H3** 15m+1m+5m vs 15m | −0.07 | −1.68..1.49 | 1.8 / −1.1 / −1.0 | 0.11 | 47.2 % | 1.32 | **FAIL** |
| **H4** 🔄+ + first/last-minute share vs 🔄+ | −0.22 | −0.67..0.16 | −0.0 / −0.2 / −0.5 | −0.45 | 59.0 % | 0.94 | **FAIL** |

**Verdict.**
- The finer cells carry the same turn information as 15m: 5m about equal, 1m noisier and weaker. Neither adds anything on top of 15m (H3).
- The first/last-minute share adds nothing on top of 🔄+ (H4).
- 15m is the right resolution. By the spec, H1/H2 alone do not justify a build: **nothing built**.
