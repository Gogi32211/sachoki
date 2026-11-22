# ZONE_4TYPE — descriptive, MINE 2004-12 only (VERIFY/HOLDOUT untouched)

98,594 zone-v2 zones. Type = context before the zone (DOWN: <EMA200 & ≥25 % off 250-bar high; UP: >EMA200 & +20 % in 120 bars)
× down-candle volume share tercile (DEMAND / MIXED / SUPPLY). ACC = DOWN+DEMAND, REDIST = DOWN+SUPPLY, REACC = UP+DEMAND, DIST = UP+SUPPLY.

**Exit direction.** Signature over the whole zone (to the exit): P(down) DIST−REACC +49 pp, REDIST−ACC +48 pp — MECHANICAL (drift inside the zone
makes both). Signature known at zone start (box bars only, `describe_atz0.py`): +10.9 / +12.5 pp (cell-adjusted +8.5 / +11.0) — real but modest.

**After the exit (Book60 market-excess vs same-direction exits in cell), at-Z0 signature:**

| type | P(up) | UP-exit x · yrs+ | DOWN-exit x (short wants −) |
|---|---|---|---|
| ACC | 62 % | −0.42 [−1.13, 0.16] · 1/9 | +0.34 |
| REDIST | 50 % | −0.23 · 4/9 | −0.31 · 3/9 |
| REACC | 65 % | +0.43 [−0.17, 1.06] · 8/9 | +0.55 |
| DIST | 54 % | +0.52 [−0.15, 1.21] · 6/9 | +0.13 |

- Upthrust idea (DIST UP exit = trap) not seen: DIST UP exits are among the best. Shorting DIST down-exits does not pay.
- ACC UP exits bad again (both signature versions, 1-2/9 yrs) — same as ZONE_ACCUM_V1 H4. REACC UP exits + in 8/9 years.
- NA (series < 250 bars) DOWN exits −1.0..−1.5, 0/9 years (young listings breaking down) — post-hoc.

## Step 2 — enter at zone START by type (entry_z0.py, MINE only)
100,476 zone starts. Direction edge does NOT monetize: DEMAND − SUPPLY at entry = DOWN −0.66 (3/9), NEUTRAL −0.45 (1/9), UP −0.16 (4/9).
ACC −0.45 [−1.01, 0.10] 2/9 (P(up exit) 57 % yet worst), REDIST +0.21, REACC +0.04, DIST +0.20. Demand box = price already rose in the box →
short-term reversal (fade-strength law). REACC − ACC +0.49 (6/9). Fourth independent read of "ACC is bad".
