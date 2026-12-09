# STOCK_CHARACTER_V1 — 30 stocks by behaviour after their own big rallies (descriptive)

App 1D bars (Studio, 2021-05 → 2026-12; NBIS / NNE / GEV / XYZ / LUNR shorter). Big rally = any pivot low (LL or HL) → the highest
high before the next pivot low, ≥ 4 ATR; 9-37 per ticker. Scores are percentile ranks WITHIN these 30 (relative, not absolute).
Full table: stock_character.csv.

| type | tickers | ATR % | first pullback median | collapse ≥ 70 % | 50 % in ≤ 2 bars | max rally volume |
|---|---|---|---|---|---|---|
| 🏗 TREND (AMD-like) | WDC, MU, VRT, AMD, GEV | 4.4 | 50 % | 27 % | 24 % | 2.4× |
| 🏦 QUIET | GLW, TSLA, KTOS, CAR, MRVL, AVGO, IBM, COHR, XYZ | 4.0 | 49 % | 27 % | 22 % | 3.9× |
| 🎢 HYPE (RGTI-like) | NBIS, SYM, IONQ, CIFR, RGTI, OUST, NNE | 8.6 | 67 % | 43 % | 44 % | 5.6× |
| 💥 SQUEEZE (CAR-2026-like) | ASTS, APLD, AAOI, IREN, CRDO, LUNR, NVTS, QBTS, AVAV | 8.7 | 57 % | 33 % | 37 % | 20.8× |

Stability (≤ 2023 vs 2024+): the exact type repeats in 9 of 25, but the volatility class (HYPE / SQUEEZE vs TREND / QUIET) in 23 of
25 — the class is a trait, the subtype is closer to a phase. CAR: QUIET for most of its history, SQUEEZE in 2024+ (the 2026 +799 %).
