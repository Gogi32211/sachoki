# STOCK_CHARACTER_OOS_V1 — 0/4: the behaviour type does not predict the next period (pre-registered, commit 37816232)

Top-500 by 2023 median dollar volume (app 1D), types scored on 2021-05 … 2023-12 (499 typed: 🎢 143 · 🏗 142 · 🏦 118 · 💥 96), outcomes
on rallies starting 2024-01+ (497 with ≥ 3 late rallies). Bootstrap over stocks, 5000.

| test (bar) | result | |
|---|---|---|
| H1 late collapse share, HYPE − TREND (≥ +10 pp, CI > 0) | +0.2 pp (−2.7 … +2.9) | NULL |
| H2 late collapse, HIGH − LOW class (≥ +10 pp) | +1.8 pp (−0.3 … +4.0) | NULL |
| H3 collapse share persists beyond ATR % (partial ρ ≥ 0.15) | ρ 0.003 (−0.09 … +0.09); plain ρ 0.02 | NULL |
| H4 late max rally volume, SQUEEZE / rest (≥ 1.5×, CI > 1) | 1.39× (1.24 … 1.63) | below the bar (real but small) |

Persistence early → late (Spearman, plain · beyond ATR %): ATR % 0.86 · spikes / yr 0.51 · 0.43 · max rally volume 0.38 · 0.26 ·
pullback median 0.10 · 0.07 · LL held 0.06 · 0.05 · shallow share 0.05 · 0.02 · blow-off share 0.08 · 0.03 · collapse share 0.02 · 0.00 ·
fast-50 % −0.04. Same type early → late 33.6 % (chance 25 %), same volatility class 63 %.

Reading: what persists is volatility and how explosive a stock's spikes are; how it behaves AFTER a rally (shallow vs deep pullback,
collapse, LL holding) is a property of the episode, not of the stock. The 30-stock typing (STOCK_CHARACTER_V1) is mostly ATR % plus
noise — not worth a display as a type.
