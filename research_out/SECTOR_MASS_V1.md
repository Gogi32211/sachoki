# SECTOR_MASS_V1 — mass-bottom days inside one sector

Sealed 2026-10-23, seal `d1d0cf2a9d730359`, k = 2. Code and output are in `research_out/sector_mass_v1/`.

**Definitions.**
- **Bottom family:** the same as 🌊.
- **Breadth:** per sector and day, with ≥ 15 liquid names.
- **Sector mass day:** breadth above that sector's MINE p98. Days within 5 sessions merge into one episode.
- **Primary test set:** "sector-specific" episodes, where market bottom breadth was < 15 % that day.

## Verdict: A NULL; B formally PASS but unstable, so no build

**Episode counts.** 105 sector episodes at p98, but **only 8 were sector-specific**. Most sector "waves" happen on market-wide sell-off days, i.e. they are 🌊-type days seen inside one sector.

**Primary tests (sector-specific, n = 8):**

| test | result [CI] | MINE / VERIFY | verdict |
|---|---|---|---|
| A sector names after the day vs that sector's normal days | +4.22 [−1.90, +10.43] | −0.01 / +8.44 | NULL |
| B firing names − non-firing names of the same sector, same day | **−6.00 [−11.12, −2.81]** | −2.84 / −9.15 | formal PASS (negative) |

**The 8 sector-specific episodes:**

| date | sector | breadth | market | A | B |
|---|---|---:|---:|---:|---:|
| 2023-02-28 | Utilities | 44 % | 12 % | +1.05 | −2.15 |
| 2023-03-09 | Financials (SVB) | 45 % | 14 % | **−8.53** | −0.94 |
| 2023-09-05 | Utilities | 45 % | 10 % | +8.72 | −3.99 |
| 2023-12-12 | Energy | 44 % | 4 % | −1.28 | −4.30 |
| 2024-01-18 | Utilities | 47 % | 9 % | +1.64 | −6.97 |
| 2026-02-04 | Technology | 28 % | 9 % | +16.33 | −18.45 |
| 2026-06-01 | Utilities | 44 % | 8 % | −0.09 | −3.24 |
| 2026-06-15 | Energy | 42 % | 4 % | +15.90 | −7.92 |

**Stability:**

| set | threshold | n | A | B |
|---|---|---:|---|---|
| sector-specific | p95 | 39 | +0.59 [−1.8, +3.1] | −0.73 [−3.0, +1.4] |
| sector-specific | p99 | 3 | | +6.4 (sign flips) |
| all episodes | p98 | 105 | +0.71 [−0.81, +2.16] | −0.24 |

## What it says

- **A sector capitulating on its own is rare** (8 at p98, 39 at p95 in five years). It does **not** reliably rebound: A is ≈ 0 over all 105 episodes and on the 39-episode version. SVB-week Financials kept falling.
- **B's negative result does not hold.** At p98, the names whose bottom setup fired did *worse* than their sector peers, but that rests on 8 episodes and disappears at p95 (39) or flips at p99 (3). It is not a usable veto.
- **The market-level 🌊 is the only breadth signal with a visible effect, and even that is five events.** Sector breadth adds nothing measurable.

## Consequence

No 🌊S chip as evidence. A purely descriptive "sector breadth" marker is possible if the user wants it, labelled as unvalidated.
