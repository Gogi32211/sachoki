# CURVE_V1 — price as an integral: acceleration, money-flow area, floor area (2026-10-24)

Spec sealed `516eb6e76569150a`, k = 5, CI level 99 %.
- **Rows:** 2.56M eligible liquid ticker-days.
- **Exit and control:** the book exit against the ATR-matched control (harness `udn_confirm_v1/common.py`).
- **Windows:** MINE 2021-10..2023-12, VERIFY 2024-01..2026-07.
- **Features:** a rolling least-squares quadratic on log close over 20, 40 and 60 bars gives velocity, curvature and R². "bend" = the curvature × (N−1)² / ATR %.

| test (registered side) | MINE | VERIFY (99 % CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|
| A early parabola: bend40 ≥ p80, R² ≥ 0.8, rising, ext ≤ 2 (> 0) | −0.14 | **−1.41 [−2.20, −0.65]** | −0.46 / −1.39 / −2.16 | FAIL, *significantly the other way* |
| B blow-off: bend40 ≥ p95, ext ≥ 4 → r20 (< 0) | −0.13 | +0.65 [−0.01, +1.36] | +0.36 / −0.38 / +2.86 | FAIL. No reversal; book-long +0.81 |
| C deceleration exit on Edge fires (> 0 vs book) | −0.16 | **−1.34 [−1.80, −0.80]** | −0.88 / −1.22 / −2.30 | FAIL. Exiting on deceleration **costs** |
| D money flow up, price flat: mf20 ≥ p80, \|p20\| ≤ 1 ATR (> 0) | **−1.77** | **−3.27 [−4.35, −2.34]** | −2.48 / −4.54 / −1.95 | FAIL, *strongly the other way, both windows* |
| E volume area at the 60-bar floor: share ≥ p80, near floor (> 0) | 0.00 | −0.13 [−0.71, +0.37] | +0.05 / −1.16 / +1.15 | FAIL (null) |

## What the data says

1. **Acceleration is not a buy signal; it leans the other way.**
   - Book adj by bend40 decile (VERIFY): deciles 1-7 sit at +0.15..+0.27; deciles 8-10 at −0.06 / +0.09 / −0.12.
   - The 20-bar ATR-matched return falls monotonically: +0.35 at decile 1, −0.12 at decile 10.
   - A clean convex curve that is not yet extended (A) is a loser: −1.4 pp, every year, every price band. A curve that already looks like a parabola is the late part of the move, not the start.
2. **The level of extension still runs; the curve does not reverse (B).**
   - Book adj by distance from EMA50 (VERIFY): < −2 ATR −0.87 · 0..2 +0.14 · 2..4 +0.38 · 4..6 +0.53 · ≥ 6 **+1.69**.
   - Strength persists over 60 bars. That is consistent with "fade strength / buy dips" being a *short-horizon* law, not a 60-bar one.
3. **Do not exit on deceleration (C).**
   - Median hold drops from 60 to 15 bars, and the mean trade from +2.07 % to +0.73 %. The win rate does not change (49 → 49 %).
   - The ATR×12 trail already handles the slow-down better. This closes the "exit geometry" question for this family of rules.
4. **"Money flowing in while price is flat" is a trap (D)**, not hidden accumulation:
   - The effect is −1.8 in MINE and −3.3 in VERIFY, every year and every price band. No single day carries it (the worst two days hold 4 % of the total).
   - Raw trade median −15 % (the stop), win rate 28 %.
   - 65 % of the flagged rows have one day carrying the 20-bar maximum volume share, and those rows score −4.87. In other words: one big up-day on huge volume, then the price goes nowhere (event / distribution).
   - Neither part alone is negative: flat price without the money-flow condition +0.24; money flow without flat price +0.06.
5. **Volume area at the floor (E) adds nothing.** It is +0.73 in $8-21 and −0.59 in $21-89, which only cancel out.

## Status
- Nothing is built. A and D point the *opposite* way from the registration. They are strong enough to be veto candidates, but a post-hoc direction cannot become a rule from data that has already been read. Next step if wanted: a forward seal read on 2027 data.
- Brain registry: `null_curve_acceleration` (A, B), `law_no_decel_exit` (C), `null_curve_floor_area` (E), `watch_flat_after_volume_spike` (D, report-only, needs a forward read).
