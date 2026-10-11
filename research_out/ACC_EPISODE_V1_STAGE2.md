# ACC_EPISODE_V1 — stages 2+3: six pre-registered hypotheses · 2026-10-12 · spec `b828a5ea4b5b638d`

**Design.**
- Data: episode table from stage 1; unique ticker-days; universe close ≥ $5 & $3M+ turnover.
- Outcome: book60 xbook (day × ATR-bucket matched).
- k=6 Bonferroni (99.17 % day-clustered CI); VERIFY 2024-01..2026-07-16 read once. No parameter fitted.

| H | A vs B | A xbook | B xbook | **A−B VERIFY** | CI | 2022 / 23 / 24 / 25 / 26 | $21-89 | verdict |
|---|---|---:|---:|---:|---|---|---:|---|
| H1 | L recovered (pos 0-0.15) vs at support, never lost | +0.59 | −0.01 | **+0.61** | 0.11..1.12 | −0.1 / −0.0 / +0.7 / +0.8 / −0.0 | +0.83 | FAIL (2/5 years) |
| H2 | ≥ 2nd wick contact of L vs 1st | +0.56 | +0.07 | +0.49 | −0.06..0.99 | −0.2 / −0.1 / +0.1 / +0.4 / +1.2 | +0.42 | FAIL |
| H3 | shallow breach (≥ −0.5 ATR) vs deep (< −1 ATR) | +0.31 | +0.56 | −0.26 | −1.09..0.60 | −0.3 / +0.3 / −0.5 / +0.2 / −0.5 | −0.47 | FAIL |
| H4 | M via lost→recovered support vs direct M | +0.53 | +0.26 | +0.28 | −0.17..0.70 | +0.2 / −0.4 / +0.2 / +0.5 / −0.1 | +0.24 | FAIL |
| H5 | recovery with fresh ABS/CLIMB/LOAD vs without | +0.58 | +0.46 | +0.12 | −0.42..0.64 | +0.2 / −0.5 / +0.4 / +0.1 / −0.3 | +0.13 | FAIL |
| H6 | control: first H breakout vs 0 | +0.09 | — | +0.09 | −0.41..0.58 | −0.4 / −0.4 / −0.1 / +0.5 / −0.1 | −0.32 | FAIL (as expected) |

All values are pp.

**Verdict: 0 / 6.**
- **H1 (spring-type recovery).** The pooled VERIFY effect is significant, but it lives in 2024-25 only: negative in 2022, 2023 and 2026. That is a regime effect, not a law.
- **H6.** The breakout control is NULL, as every breakout test in this app has been.
- **Overlap with existing edges.** A ticker-days overlap Zone-Retest 7-37 % and the Wyckoff/Spring layers ≤ 5 %, so the events are mostly new. They are just not reliable.
- **Absolute A xbook** is about +0.5 pp for the support events (descriptive, untested). That is small next to the book's validated edges (+2..+5 pp).

**Nothing built.** The stage-1 table stays as a descriptive layer.
