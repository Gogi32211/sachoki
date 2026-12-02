# ZFLOOR_COIL_V1 — floor holds while the range narrows (sealed 2026-12-02)

**Question.** The user sees Z10 / Z11 bars before rises — adjacent or one bar apart, often two Z10, sometimes a Z6 between (RGTI 2024-11, 2025-09) — and Z10 → T9, where the range keeps narrowing and price cannot go lower. All of Z10, Z11, T9 keep the body bottom at or above the previous body bottom. Do these patterns precede a 20-day rise?

**Arms (stamped on t, entry next open, same chain, signal_engine formulas recomputed from the frame).**
- H1 two Z10/Z11 within 3 bars · H2 Z10/Z11 · Z6 · Z10/Z11 · H3 two inside-body bars in a row (Z10 T9 T10 Z9) · H4 Z10 → T9.
- Controls: a lone Z10/Z11 as known at t (H1, H2); a single inside bar (H3, H4).

**Universe.** Liquid-500 (point-in-time) decides; all eligible stocks reported.

**Measure.** h20 = close t+20 / open t+1 − 1. Decides: M20 = h20 − same-day L500 mean (v3, bar +0.19, block bound > 0 at α = 0.05/4, VERIFY > 0). Beside it: D_ctrl = matched excess of the arm − matched excess of its control; BIGUP / BIGDN (+20 % / −20 % touched within 20 days) lift vs the control in the same year × ATR × price-band cell.

**First test (MINE 2004-12).** STOP if D_ctrl < +0.19 and BIGUP lift < 1.2.

**Windows.** MINE 2004-12, VERIFY 2013-21 (purged), HOLDOUT 2022-26 descriptive (the idea came from 2024-25 charts).

**Contract.** Recomputed codes must agree ≥ 95 % with the app's zone_pcross tz (2015, 2024), else abort before outcomes.

Prior art: SEQ14_ZT1011_V1 0/3, ZONE1011_BREAK_V1 0/4, Z10 alone ≈ 0; 🧊 Coil-Floor overlap reported.
