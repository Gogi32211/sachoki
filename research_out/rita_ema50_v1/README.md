# RITA_EMA50_V1 — NULL for RITA. The direction is right, and it is GENERAL, not RITA-specific.

| | |
|---|---|
| Hypothesis (user) | RITA entry signals work better near the daily EMA50. |
| Test | Seal `814477e8d0577ba0`. 99,480 entry bars, 2021-10 → 2026-07. dist = (close − EMA50) / ATR14. Near means \|dist\| ≤ 1, far means > 2. k = 2, α = 0.025. |
| Gate | ✗ T1, near signals: VERIFY +0.84 [+0.30, +1.38] with every year positive, but < +1 pp and MINE −0.13. ✗ T2, near − far within code: +0.53 [−0.05, +1.09], MINE −0.18. The ladder IS monotone. |
| Verdict | **NULL** under the sealed rules. |

## Ladder of \|dist\| (VERIFY mean adj, n)

| \|dist\| in ATR | 0-0.5 | 0.5-1 | 1-2 | 2-4 | 4+ |
|---|---|---|---|---|---|
| RITA entry codes | **+1.06** (5,693) | +0.67 (7,390) | +0.76 (19,707) | +0.13 (27,767) | 0.00 (3,661) |
| Edge-board fires (descriptive) | +0.56 (50,591) | +0.57 (47,623) | +0.57 (90,062) | −0.03 (110,314) | **−0.68** (27,503) |
| CMP / DCL / BASE / 4BR (descriptive) | +1.02 / +1.08 / +1.45 / +1.13 | | | −0.28 / −0.25 / −0.55 / +0.06 | |

- Above vs below EMA50 among the near signals: +0.85 vs +0.82, no difference.
- Per entry code, LBR, PCONT and BR fall off with distance most clearly.
- TCPB is the exception: worse when very near (−0.87 at 0-0.5).

## Reading

The user's observation is right in direction. Signals close to EMA50 do better than extended ones, and the decline with distance is steady.

But it is not specific to RITA. **Our Edge fires show the same pattern:**
- within 2 ATR of EMA50: +0.57;
- at 2-4 ATR: about 0;
- beyond 4 ATR: −0.68.

So the information is "do not buy extended", a general property and in line with POSTRUN / HUMP. RITA does not hold it on its own.

For RITA the sealed bar was missed: below +1 pp, and MINE ≤ 0.

**Next candidate (not tested here):** EMA50 distance as a general Edge-fire gate. A fire more than 2 ATR from EMA50 is ≈0, and beyond 4 ATR it is negative. That needs its own sealed test with MINE first, and per the user's rule a veto waits for a forward read.
