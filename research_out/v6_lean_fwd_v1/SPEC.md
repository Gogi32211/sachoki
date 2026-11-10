# V6_LEAN_FWD_V1 — forward seal (2026-11-10)

**Parent.** V6_LEAN_V1 (99ad5e0b2d1c0dcf). On 2004-21:
- H2 pool ranking: +0.55, SUPPORTED. Placebo p95 +0.45, so most of it is the RS-held part.
- H1: WEAK.

**Question.** On fires after today, does V6-lean still rank inside the day's pool of edge fires? Each part counts +1, fixed:
- 🏆 sector-RS held ≥ 21 days;
- 🧊 Coil-Floor;
- any 🕐DR.

The test takes, per day, V6 ≥ 2 minus the rest of the same day's pool. Measure: lake A_book60. Pool: any live `EDGEP:*` code (Coil-Floor = `EDGEP:🧊CF`, DR = `EDGEP:🕐DR`).

**Windows.**
- Fires: 2026-11-11 to 2027-11-10.
- Interim (descriptive) on or after 2027-05-11.
- Final on or after 2028-02-08.
- Dry run on 2022-02-16..2026-08: a pipeline check only. The components were built with 2021-26 in view.

**Bar** (k = 1, α = 0.05). CONFIRMED needs all of:
- Δ ≥ +0.19;
- block bound > 0;
- Δ > placebo p95 (Coil-Floor / DR permuted within the day's pool, RS kept);
- ≥ 150 paired days;
- ≥ 100 tickers with V6 ≥ 2.

Else NOT_CONFIRMED.

**Action.** If CONFIRMED, a Brain proposal goes to the user: pick V6 ≥ 2 first inside the day's pool. The user decides.

**Amendment A1** (before any outcome was read; the first dry run returned 0 pool rows). The lake's `EDGE:*` atoms are the 2004-21 history only, so the read switches to the live `EDGEP:*` codes. This supersedes seal c8ef5ed1fb7a31ce.
