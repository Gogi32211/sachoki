# V6_LEAN_V1 — sealed spec (2026-11-10)

**Score.** V6-lean (0-3) has weights fixed in advance; nothing is fitted:
- 🏆RS intact ≥ 21 days: +1;
- 🧊Coil-Floor fire on the bar: +1;
- any 🕐DR-family fire on the bar: +1.

Each part was validated alone on 2004-21. Only their sum is tested here.

**Left out:**
- E1: exists only from 2013;
- ev ≤ 1 veto: opposite sign on 20 years;
- LS ≤ 10 veto: forward read pending.

**Hypotheses.** k = 2, α = 0.025 one-sided, side +.
- **H1:** V6 ≥ 2 minus RS alone (RS21, no Coil-Floor, no DR), within the same cell (year × price band × ATR quintile). Lake A_book60 market-excess.
- **H2:** inside the day's pool of edge fires (edge_hist v1+v2), V6 ≥ 2 minus the rest of the same day's pool, paired by day.

**Placebo.** 200 draws. Coil-Floor and DR are permuted within each day (for H2, within each day's pool) with RS21 kept. Δ must beat the placebo p95.

**Windows.**
- MINE: 2004-12.
- VERIFY: 2013 to 2021-09; the fire tables end there.
- Purge: 61 bars.
- No HOLDOUT: there are no fires after 2021-09.

**First test.** Both hypotheses STOP (final) if either holds:
- the H1 Δ on MINE is < +0.10;
- V6 ≥ 2 falls on fewer than 200 days.

**Bar.** SUPPORTED needs all of:
- Δ ≥ +0.19;
- block bound > 0;
- MINE and VERIFY both > 0;
- Δ > placebo p95;
- ≥ 200 days and ≥ 100 tickers.

WEAK: Δ ≥ +0.095 with day bound > 0. Else NULL.

**Action.**
- SUPPORTED: a V6 Superchart row and a forward-seal proposal.
- NULL: no V6 row, and the V4 / V4-U tooltips say "does not rank".

Nothing changes in the Brain without the user's ✅.
