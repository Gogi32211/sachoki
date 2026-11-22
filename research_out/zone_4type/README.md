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

## Step 3 — ZONE_FAKEOUT (fakeout.py, MINE only)
Exit closes back inside the box ≤ 5 bars: UP 36.7 %, DOWN 42.7 % of exits. After the return, within 20 bars: SAME side again 63-67 %, opposite
side only 23.5 % (failed UP) / 24.5 % (failed DOWN) vs in-box base 35.6 % / 43.1 % → "fake out then reverse" is RARER than baseline (first test fails;
partly distance: the return row sits at the near edge).
Money (entry next open after the return): failed DOWN (spring-like) +0.41 [0.06, 0.73] 7/9 vs in-box rows but +0.09 vs down exits that stayed out
(≈ any down exit = buy-weakness law). Failed UP (upthrust-like) −0.57 [−0.82, −0.32] 1/9 vs in-box, −0.17 [−0.42, 0.07] 4/9 vs breakouts that held.
Wyckoff types add nothing clear (spring in ACC +0.6..0.9 n 710, CI ∋ 0; upthrust in DIST ≈ 0). Post-hoc label "opposite exit happened" ±6-8 pp = not knowable at entry.

## ZONE_FAKEOUT_RATE (descriptive, structure only, 2004-2026) — `fakeout_rate.py` → `FAKEOUT_RATE.json`
284k zone exits (UP 160k / DOWN 124k), right-edge censored. Close back inside the box within 1/2/3/5/10/20 bars:
UP 10 / 20 / 27 / **37** / 51 / 63 %, DOWN 11 / 21 / 29 / **40** / 54 / 66 %. FULL fakeout (back ≤ 5 bars AND opposite exit ≤ 20 bars
later) = **UP 8.8 %, DOWN 10.4 %** of exits; given a return, opposite exit only 24-26 % (in-box base 36-43 % → a failed exit makes the
opposite break LESS likely). Stable across eras (±2 pp), bands and Wyckoff types. Only real dial = exit strength: 0.5-0.75 ATR beyond the
box 48-51 % return ≤ 5, ≥ 1.5 ATR 14 %; volume ≥ 2.5× avg 25 % vs < 1× 41-45 %.

## ZONE_FAKEOUT_BY_TYPE (descriptive, structure only, 2004-2026) — `fakeout_by_type.py` → `FAKEOUT_BY_TYPE.json`
Types barely matter: back ≤ 5 bars 37-42 %, full fakeout 7-12 % in all four, both sides; after a return the same side again 61-67 %.
Largest type gaps: DOWN exits from UP-context zones (REACC / DIST) return more (41.6 % vs 36.8-38.1 % in DOWN context, full fake 11-12 %;
2022-26 smaller, 37 / 35 %); UP exits from REDIST have the fewest real reversals (full fake 7.3 %, opp 19.5 %; 16.7 → 19.8 → 22.6 % by era).
Exit strength dominates inside every type (weak = < 0.75 ATR & vol < 1.5×: 47-54 % return; strong = ≥ 1 ATR & vol ≥ 1.5×: 19-24 %);
weak DOWN exits from REACC / DIST are the top cell (54 % return, 14-15 % full fake). POST-HOC: a strong exit that does return reverses
more often (opp 25-31 %, mid-box 48-54 %), small n (~200-700 returns per cell).
