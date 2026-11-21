# MDRY_RALLY_V1 · H3 liquidity check (post-seal, descriptive, 2026-11-21) — H3 = a thin-stock proxy → CLOSED

1m dry% (frozen m1.py) recomputed for 32.9k DRY events (liq_check.py, data/dp.parquet).

- Spearman of dry% with: log $-volume −0.53 · zero-minute share +0.66 · the name's normal thinness +0.60 · dry share among TRADED minutes −0.03.
- Top dry% tercile: median 48 % zero minutes (bottom tercile 9 %); 66 % of it sits in the two thinnest $-volume quintiles.

| top − bottom tercile (cells) | MINE | VERIFY | HOLDOUT | 04-21 | block | years − |
|---|---|---|---|---|---|---|
| sealed cells year × price band (re-run) | −0.19 | −1.15 | −1.02 | −0.67 | −0.015 | 12/18 |
| year × $-volume quintile | −0.13 | −0.54 | **+0.28** | −0.34 | +0.28 | 11/18 |
| dry among traded minutes, year × $vol q | −0.12 | −0.17 | −0.22 | −0.14 | +0.53 | 10/18 |
| zero-minute share, year × $vol q | −0.12 | +0.40 | −0.18 | +0.14 | +0.81 | 9/18 |

Liquid names only (top-2 $vol quintiles): T0 −0.39 vs T2 −0.52 (Δ −0.13), HOLDOUT T0 +1.47 / T2 +1.53. Thin names (bottom-2): T0 +0.03 vs T2 −0.50.
(The single-key sub-contrast rows in liq_check.out print delta nan — a reindex bug; the T0/T2 means above are correct.)

Verdict: the H3 WEAK effect is mostly "thin stock" (zero minutes) — matched on liquidity it halves, flips sign in HOLDOUT and loses its bound;
true minute-level dryness among traded minutes adds ≈ −0.14 with no bound. No forward seal.
