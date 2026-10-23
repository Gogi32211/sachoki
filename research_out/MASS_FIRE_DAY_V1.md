# MASS_FIRE_DAY_V1 — when bottom setups fire on many stocks the same day

Sealed 2026-10-23, seal `4e3449e87f105da9`, k = 2. Code and output are in `research_out/mass_fire_day_v1/`.

**Breadth.** For each day, the share of liquid names on which any bottom-family setup fired. The family is: QZC, WSH, D+L1, CAP, H1B, 👑Z1G, 🧲Z9HL, 🌉v2, 🌉Z1G4, 💤ZAT, 🧊CF, SPR, 🎯3.

**Mass day.** Breadth above the MINE 99th percentile (32 %). Mass days within 5 sessions of each other merge into one episode.

## Verdict: 0 / 2

| test | result [CI] | MINE / VERIFY | verdict |
|---|---|---|---|
| A random long after a mass day − other days | +6.42 [−3.31, +18.19] | +3.18 / +24.6 (VERIFY = 1 episode) | NULL |
| B bottom fires on mass days − on other days (vs control) | −0.05 [−1.78, +1.77] | −0.39 / +1.24 | NULL |

**The five episodes:**

| first day | breadth | random long (book exit) | SPY +20 / +60 | fires | fires vs control |
|---|---:|---:|---|---:|---:|
| 2022-01-28 | 33 % | −7.32 | −1.0 / −5.7 | 651 | +3.17 |
| 2022-06-16 | 34 % | +7.93 | +4.5 / +7.6 | 636 | −1.86 |
| 2022-09-23 | 38 % | +4.80 | +2.2 / +3.7 | 1,322 | −0.60 |
| 2023-03-13 | 38 % | +0.67 | +4.9 / +9.2 | 1,338 | +0.05 |
| 2025-04-04 | **61 %** | **+26.09** | +15.2 / +26.8 | 3,749 | +1.76 |

Non-mass days: random long +0.01, bottom fires +0.55 vs control.

**Stability across thresholds:**

| threshold | episodes | A | note |
|---|---:|---|---|
| p95 | 18 | +0.04 | nothing |
| p98 | 9 | +3.9 [−1.2, +8.6] | |
| p99.5 | 4 | +10.9 [+4.7, +21.5] | only the most extreme, n = 4 |

**ANY-edge breadth p99 (7 episodes)** adds 2022-02-24 (−8.6), 2022-10-13 (+4.9) and 2024-08-05 (+8.5).

## What it says

- **Mass bottom days do mark real market lows more often than not.** SPY's 60-day return was positive in 4 of 5. But the early-2022 ones (01-28, 02-24) were bear-market bounces that failed.
- **There are too few to be a rule.** Over 5 years there are 5-7 episodes, and one (Apr-2025) carries most of the mean. With a broader threshold (18 episodes) the effect is zero. Only the four most extreme days are positive, and four is not evidence.
- **Selection does not matter on those days (B ≈ 0).** The names that fired did not beat other names of the same ATR. Everything rebounded together, so any money made there was *timing*, not stock picking. This is the same mechanism behind MINED_COMBO_AUDIT_V1 and ⟲ROW-in-zone.
- **The useful consequence is about accounting.** A setup or combo whose record leans on these handful of days (2022-06/09, 2023-03, 2024-08, 2025-04) is measuring the market's rebound, not its own edge. Counting distinct days and capping one day's share is the defence.

## Consequence

No build. A descriptive breadth line is possible on request: "bottom breadth today X %", the same for every ticker.
