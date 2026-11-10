# V6_LEAN_V1 — H1 WEAK · H2 SUPPORTED (1 of 2)

Seal 99ad5e0b2d1c0dcf, lake 2026-11-10T09:22:40. The universe is 10.6 M eligible rows over 4,328 days (2004 to 2021-09). Fire-table join 100 %. First test passed: H1 MINE +0.38, and V6 ≥ 2 on 4,227 days.

| | Δ 2004-21 | MINE | VERIFY | block bound | day bound | years + | placebo p50 / p95 | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 V6 ≥ 2 − RS alone (cell-matched) | +0.19 | +0.38 | **−0.04** | −0.06 | +0.08 | 10/18 | −0.13 / −0.05 | **WEAK** |
| H2 V6 ≥ 2 − rest of the day's pool | **+0.55** | +0.49 | +0.61 | **+0.24** | +0.39 | 14/18 | **+0.28 / +0.45** | **SUPPORTED** (1 % of placebos ≥ real) |

**Levels** (A_book60 market-excess; median raw %):

| V6 | rows | M | median raw % | MINE / VERIFY |
|---|---|---|---|---|
| 0 | 7.09 M | −0.18 | −0.89 | |
| 1 | 3.33 M | +0.36 | −0.06 | |
| 2 | 180 k | **+0.49** | +0.89 | +0.51 / +0.48 |
| 3 | 15.7 k | +0.32 | +0.97 | |

V6 = 3 is lower than V6 = 2, so the score is not monotone.

**Components** (MINE / VERIFY, then pooled):

| component | MINE / VERIFY | pooled |
|---|---|---|
| RS21 alone | +0.12 / +0.60 | +0.36 |
| Coil-Floor alone | +0.45 / +0.41 | +0.44 |
| DR alone | +0.50 / +0.25 | +0.38 |
| **RS21 + Coil-Floor** | +0.60 / +0.51 | **+0.56** (the best pair) |
| RS21 + DR | +0.40 / +0.38 | +0.39 (≈ RS alone) |
| Coil-Floor + DR | +0.49 / +0.14 | +0.33 |

**Reading.**
- **H2 passes the sealed bar, but most of it is 🏆RS ≥ 21 days.** The placebo keeps RS21 and shuffles Coil-Floor / DR, and it alone gives +0.28 at the median. The parts add about +0.1 to +0.27 over that.
- **This differs from RANK_POOL_V1** (RS intact IC +0.000 inside the registry pool) in two ways:
  - **RS definition:** the *held* RS (≥ 21 days) is used here. Fresh RS is the bad part (RS_AGE_V1).
  - **Pool:** the pool is wider (all 20-year edge fires, not the registry picks).
- **H1 is WEAK.** V6 ≥ 2 over RS alone holds in MINE (+0.38) but not in VERIFY (−0.04), and the block bound is < 0.
- **DR adds ≈ 0 on top of RS.** Coil-Floor adds about +0.2.
- **No HOLDOUT:** the fire tables end 2021-09, so 2022-26 cannot be scored.

**Action (spec).**
- A V6 Superchart row is built (display).
- A forward seal is proposed to the user.
- Nothing changes in the Brain without the user's ✅.
