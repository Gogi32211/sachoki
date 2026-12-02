# ZFLOOR_COIL_V1 — 0/4 (H1 STOP · H2 NULL · H3 STOP · H4 STOP)

Seal `053a4afaff222922` (spec commit fdb7cd29). Liquid-500, h20 market-excess M20 decides (v3, bar +0.19, α 0.0125).

| | event | L500 n | MINE M20 | VERIFY M20 | HOLDOUT M20 (desc.) | pooled 04-21 M20 · block bound · years | Δ vs control (pooled) | +20 % lift MINE | verdict |
|---|---|---|---|---|---|---|---|---|---|
| H1 | two Z10/Z11 ≤ 3 bars | 14,354 | −0.14 | −0.21 | +0.25 (med −0.23) | −0.18 · −0.42 · 7/18 | −0.05 | 1.00 | STOP |
| H2 | Z10/Z11 · Z6 · Z10/Z11 | 913 | +0.44 | −0.93 | +1.61 (med −0.50) | −0.31 · −1.36 · 7/18 | −0.01 | 0.96 | NULL · ≈ control |
| H3 | two inside bars in a row | 21,961 | +0.15 | −0.03 | −0.13 | +0.07 · −0.12 · 10/18 | +0.04 | 0.93 | STOP |
| H4 | Z10 → T9 | 1,191 | +0.05 | +1.01 | +1.44 (med +0.97) | +0.51 · −0.11 · 15/18 | +0.54 | 0.74 | STOP |

- Contract: recomputed codes = the app's codes on 1.95 M app-coded rows (99.9-100 %); the zone store leaves ~31 % of bars uncoded — the first run compared those too and aborted before outcomes; the comparison was restricted to app-coded rows (implementation fix, no outcome seen). RGTI sanity: H1 2024-11-20 / 2025-09-08 / 2025-12-02, H2 2025-09-08 — all found.
- Big moves: the patterns do NOT make +20 % runs more frequent (lift 0.7-1.0 in MINE, 0.7-1.3 later); RGTI's +405 % / +174 % were the stock, not the pattern.
- H4 (post-hoc, descriptive only): positive in 19 of 23 years, small in 2004-12 (8/9 yrs, ≈ +0.2 except 2007 −2.2), larger later (eras +0.25 / +0.81 / +1.29 / +1.44); fewer −20 % drops later (lift 0.67-0.76); all-universe VERIFY +0.33 / HOLDOUT +0.62. STOP is final; only a new forward seal could test it.
- Context splits are era-unstable: "floor held" is worse than "floor broken" in 2004-21 for H1 (−0.37 vs +0.30) and better in 2022-26 (+0.39 vs −0.16). With a 🧊 Coil-Floor fire in the prior 5 bars H3 +0.76 (n 840, 2004-21) but −1.12 in 2022-26.
- SPY-regime split failed (SPY is not in the stitched stock frame) — reported as unavailable.
