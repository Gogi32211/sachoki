# REGIME_STYLE_V1 — RESULT (spec 0941c17) · 0 SUPPORTED, H2 WEAK

States (sessions): BULL_LO 2,757 · BULL_HI 1,710 · BEAR_HI 954 · BEAR_LO 180 (+220 warm-up). OS events 680k, MOM events 2.78M.
(One code fix before any output was seen: string concatenation of state labels — np.char.add.)

| H | MINE | VERIFY | HOLDOUT | MV | verdict |
|---|---|---|---|---|---|
| H1 bear episodes: OS − MOM > 0 | 12 ep, mean +0.12, 33 % right sign | 6 ep, +0.80, 83 % | 8 ep, −0.38, 50 % | 18 ep, +0.35, 50 %, bound −0.62 | NULL (STOP) |
| H2 calm-bull episodes: OS − MOM < 0 | 18 ep, −0.63, 56 % | 30 ep, −0.99, 70 % | 11 ep, −0.25, 45 % | 48 ep, −0.86, 64.6 %, bound −0.01 | WEAK |
| H3 trend switch vs always-MOM | Δ +0.15 | +0.04 | +0.16 | +0.09, block bound +0.003 | NULL (Δ < 0.3) |

**Pooled state table (A2, OS / MOM; descriptive):**
| state | 2004-12 | 2013-21 | 2022-26 | breadth (median share > EWM50) |
|---|---|---|---|---|
| BULL_LO | −0.10 / −0.11 | −0.46 / **+0.34** | −0.93 / **+0.82** | 67 % |
| BULL_HI | −0.28 / **+0.52** | −0.56 / **+0.71** | −0.64 / **+0.86** | 58 % |
| BEAR_LO | −0.35 / −1.68 | (3 days) | +0.31 / +0.05 | 51 % |
| BEAR_HI | **+0.40** / −0.38 | **+0.95** / +0.14 | **+0.17** / −0.69 | 31 % |

Pooled: bull → strength, bear + high vol → oversold, in all three windows. Per episode the bear side is not consistent:
long/deep bear runs favour OS (2008-09 +1.63, 2011 +1.93, 2015 +0.77, 2016 +4.14, 2018-19 +2.22, 2022 +1.19 / +3.20), short 10-20-session dips favour MOM (2004-05, 2010, 2022-02, 2023-03, 2025-03, 2026-03: −1.1 … −3.4); 2020 Covid −2.57.
Post-hoc (NOT tested): "bear state already lasting ≥ ~20-40 sessions" — knowable at the time — might separate the two; needs its own seal.
