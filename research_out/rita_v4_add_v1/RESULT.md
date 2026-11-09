# RITA_V4_ADD_V1 — 0/3 (TEST STOP · RC STOP · CMP WEAK) — seal e7c56d3b0e05ea92

At the same V4 decile × band × ATR quintile × day, vs bars with no RITA code on t-5..t (Book60, market-excess, pp).
Frame ends 2026-10-28 (stitched hist), so the last matured events are ~2026-08.

| code | Δ | block bound (α .0167) | day bound | 2021-23 | 2024-26 | years + | placebo p99 | in V4 dec 9 | verdict |
|---|---|---|---|---|---|---|---|---|---|
| TEST | +0.04 | −0.33 | −0.19 | **−0.30** | +0.23 | 2/6 | +0.19 | 31 % | NULL (first-test STOP) |
| RC | +0.21 | −0.41 | −0.20 | **+0.01** | +0.19 | 4/6 | +0.32 | 31 % | NULL (first-test STOP) |
| CMP | **+0.41** | −0.08 | +0.16 | +0.16 | +0.55 | 4/6 | +0.18 | 10 % | WEAK |

- No code reaches FORWARD_CANDIDATE, so per the spec no forward read is opened.
- CMP is beyond its size-matched placebo (0 of 500 ≥ +0.41) but the block bound is < 0 (2025 = +0.99 carries it; 2021-22 ≤ 0).
- Post-hoc (cannot decide anything): CMP adds where V4 is low (dec 0-3 +0.78, 4-6 +0.52, 7-9 −0.12) and in < $21 (+1.37; ≥ $89 −0.16);
  top-20 tickers removed +0.35. TEST/RC sit high in V4 (mean decile 7.0 vs 4.5) — V4 already sees them.
- Raw: CMP arm +0.48 % mean / −2.10 median vs its base cells +0.29 / −2.85.
