# REGIME_SPLIT_V1 — 0/12 SUPPORTED (seal 0570d6b811a18ab4)

**Verdict.** No signal × segment passes the bar. One WEAK, segment-specific result: Washout in STRESS. One WEAK general result: HB15 in BROAD. Read together with REGIME_ANALOG_V1, the three regimes give a consistent post-hoc picture:
- **Calm markets** (ANALOG and BROAD) suit structure and compression: Coil-Floor and HB15.
- **STRESS** suits capitulation: Washout and G3.

| signal | ANALOG (today-like) | STRESS | BROAD | verdicts (STRESS / BROAD) |
|---|---|---|---|---|
| HB15 | +0.43 | +0.04 (pl 0.03) | **+0.31** (M +0.38, V +0.20, 16/26) | STOP / **WEAK, GENERAL** |
| G3-gap | −0.50 | **+0.42** (M +0.50, V +0.31, 15/23, pl 0.96) | −0.09 | NULL / STOP |
| Washout | −0.21 | **+0.67** (M +0.44, V +1.03, pl **1.00**) | −0.41 (pl 0.02) | **WEAK, SEGMENT_SPECIFIC** / STOP |
| T1-CapBounce | +1.13 (thin) | −0.80 | +0.27 | STOP / STOP (n ≈ 450, noise) |
| D+L1 | −0.85 | −0.01 | +0.24 | NULL / STOP |
| Atomic | −0.11 | +0.18 (16/23) | −0.07 | STOP / STOP |
| 🧊 Coil-Floor (control) | **+0.92** | +0.12 (pl **0.00**) | **+0.84** (19/25, bound +0.37) | — |

Segments: STRESS = 1,274 days in 24 episodes (SPY < EMA200 or volatility in the top 30 %). BROAD = 2,239 days in 26 episodes.

**Why none passes.**
- **Washout in STRESS:**
  - the median is −1.9, so the result is tail-made;
  - only 11/23 episodes are positive, and the block bound is −0.07;
  - single years swing hard: 2012 +7.4, 2013 −5.0.
- **G3 in STRESS** has a block bound of −0.18.
- **HB15 in BROAD** stays under +0.5.

**Post-hoc pattern (needs a forward test).**
- Coil-Floor stops working in STRESS: +0.12, at the placebo 0th percentile.
- Washout stops working in calm markets: −0.41 and −0.21.
- So the regime decides **which** setup works, rather than **whether** any works.
- D+L1 does not fit the pattern: it is near zero everywhere.
