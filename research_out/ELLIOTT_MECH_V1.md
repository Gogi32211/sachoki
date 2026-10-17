# ELLIOTT_MECH_V1 — a mechanical Elliott count adds nothing to "the down-swing ended" (2026-10-17)

**Question (user: "ელიოტის ტალღებზე რა ფიქრობ?" → "კარგი აზრია" → "ki").** Elliott is non-falsifiable as practised (counts are revised after the fact), and its building blocks — Fib ratios, measured moves, shape analogs, multi-bar geometric sequences — are all already null in this book. The one honest test left is a fully MECHANICAL count. Spec sealed `e188c77bf383115a`, k = 4, VERIFY 2024-01-01..2026-07-20 read once (every path resolved before the 10-16 data edge).

**Design.** ZigZag on 1D bars: a pivot is confirmed when price moves ≥ 3 × ATR(extreme bar) against the running extreme; the signal is stamped at the CONFIRMATION bar (no pivot-stamp lookahead). 282k pivots over 5.5M bars (median swing 4–5 bars). Count rules at a confirmation bar from the previous pivots of the same ticker:
- **LONG_53** (low pivot Lc): L0<H1>L2<H3>L4<H5 with L2>L0, H3>H1, L4>H1 (no overlap), H5>H3, then A-B-C down with La<H5, Hb<H5, Lc<La, Lc>L0 → "impulse done, correction done, new impulse due". 937 fires = **0.98 % of all low pivots**.
- **TOP_5** (high pivot H5): the impulse alone → Elliott predicts the ABC correction, so a long entry here should be WORSE than its control (veto/exit cell). 4,647 fires = 4.9 % of high pivots.
- Controls: every other confirmed low / high pivot (same 3-ATR mechanism, no count). Contrast stratified by signal date × price band × ATR% quintile, weighted by signal count; book exit (15 % stop, 12·ATR trail, 60 bars); day-clustered bootstrap CI at α = 0.05/4.

## Results (Δ = signal − matched control, pp)
| cell | band | MINE Δ | **VERIFY Δ [CI]** | VERIFY years 2024 / 2025 / 2026 | win sig / ctl |
|---|---|---|---|---|---|
| LONG_53 | 21-89 | +0.98 (n 142) | **+0.60 [−2.98, +5.13]** (n 274) | −0.35 / +1.41 / +0.46 | 46.7 % / 49.6 % |
| LONG_53 | 8-21 | −1.26 (n 57) | **−1.73 [−6.22, +3.81]** (n 167) | −1.45 / −0.29 / −4.00 | 41.9 % / 52.1 % |
| TOP_5 | 21-89 | +0.91 (n 566) | **+0.93 [−0.73, +2.52]** (n 1,415) — wrong sign for Elliott | +0.38 / +3.42 / −0.90 | 43.8 % / 47.6 % |
| TOP_5 | 8-21 | +0.74 (n 310) | **−1.64 [−3.81, +0.87]** (n 880) | −2.21 / −0.15 / −2.56 | 35.8 % / 46.7 % |

Inside the ⚖️ EVIDENCE ladder (VERIFY, both bands): LONG_53 at ⚖️ 2-3 Δ +0.81 [−3.98, +6.52], at **⚖️ 4+ Δ +0.10 [−3.70, +4.21]** — the count adds nothing to the axes; TOP_5 at ⚖️ 4+ Δ −0.14. Population context: a confirmed LOW pivot (= price already rallied 3 ATR off the low) earns +0.93 vs a confirmed HIGH pivot (= price already fell 3 ATR off the high) +1.20 — the pullback law again, in the opposite direction from the Elliott reading.

## Reading
1. **0 / 4 cells pass.** Every CI straddles zero; the LONG_53 point estimates have the wrong sign in 2024 ($21-89) and every year in $8-21; the "5 up → ABC down" cell is positive in the quality band (the correction Elliott predicts does not show up as under-performance).
2. **The count is rare and empty.** 1 % of down-swing ends satisfy the full 5-3 grammar, and those 1 % behave like the other 99 % — the count sorts pivots at random with respect to forward return.
3. **What Elliott gets right is already in the book under other names:** buying a down-swing's end after it has turned (pullback), the EVIDENCE axes at bottoms, divergence inside a zone; what is its own — the count and the ratios — measures nothing. Consistent with fractal (IC≈0), cup/AM-GM, harmonic and SEQ3 nulls: 1D price SHAPE is noise.

## Verdict
NULL, as registered. Line closed; nothing built, nothing displayed. Elliott stays out of the app. Artifacts: `elliott_mech_v1/{spec.json, run.py, out.txt, pivots.parquet}`.
