# LIQUIDITY_V1 — Fed Net Liquidity, credit and dollar states vs a random long and vs EDGE fires

Sealed 2026-10-23, seal `f7de59424a795339`, k = 4. Code, spec and `out.txt` are in `research_out/liquidity_v1/`. The FRED CSVs are in `data/macro/`.

**Point-in-time.** Every series is used only from the day it was actually known:

| series | usable from |
|---|---|
| Net Liquidity (NL = WALCL − TGA − RRP) | Friday after its Wednesday date |
| BAA10Y (credit spread) | +1 day |
| DTWEXBGS (dollar) | +8 days |
| T10Y2Y (curve) | +1 day |

## Verdict: 1 / 4 formal PASS (B2), and it is two episodes

**Pre-registered tests** (Δ = state days − other days, mean pp per entry; CI = 20-day block bootstrap):

| test | MINE Δ (CI) | VERIFY Δ (CI) | VERIFY years | verdict |
|---|---|---|---|---|
| A1 random long, NL up-trend | +3.26 [−1.79, +8.10] | +0.80 [−2.02, +3.82] | +0.2 / −0.4 / +3.0 | NULL |
| A2 random long, NL 4-week drop < −3 % | +0.54 [−4.66, +6.57] | +0.66 [−5.58, +5.89] | −2.7 / +2.2 / – | NULL |
| B1 EDGE fires (vs control), NL up-trend | −0.29 [−0.86, +0.26] | +0.13 [−0.50, +0.83] | 0.0 / +0.4 / −0.1 | NULL |
| B2 random long, credit widening (BAA 20d Δ > MINE p90 = +0.27 pp) | +0.22 [−5.01, +5.46] | **+13.83 [+1.43, +19.95]** | +2.9 / +15.6 / – | **formal PASS** |

**Audit of B2** (record magnitude → audited first). VERIFY has only 13 state days in 3 spells:

| window | episodes | days |
|---|---|---|
| VERIFY | 2024-08-06 (yen-carry unwind) | 1 |
| VERIFY | 2025-04-04 .. 04-23 (tariff crash) | 12 |
| MINE | 2022 Feb-Mar, May, Jul, Oct; 2023 Mar-Apr (SVB) | 57 |

- In VERIFY the effect is "a long bought in the April-2025 panic earned +15 %": one episode.
- MINE (+0.22) has the same sign only nominally.
- The direction is the **opposite** of the registered expectation: credit widening was followed by *better* longs, not worse. That fits the book's "buy fear" law, but here it rests on 1–2 events.

**Descriptive:**

| state | MINE | VERIFY | note |
|---|---|---|---|
| USD 20d surge | +2.57 | −0.39 | flips |
| Curve inverted | +6.22 | +0.60 | 2-3 spells — the M2 problem again |
| USD surge on EDGE | −0.09 | −0.81 | |
| Credit widening on EDGE | +0.52 | +1.02 | n.s. |

## What it says

- **Net Liquidity changes often** (12 / 20 spells per window), unlike M2. So it *is* testable.
- **But the trend does not separate good from bad days for a random long** (A1). In MINE the up-trend looked +3.3 better, but VERIFY is +0.8 and its years are mixed.
- **Its 4-week drops do nothing either** (A2).
- **EDGE fires work the same whatever the liquidity state** (B1 ≈ 0). The relative edge is independent of macro, as expected.
- **The only notable thing is credit-panic days** (BAA spread jumping). The random long bought there did well afterwards in VERIFY. That is two crashes (Aug-2024, Apr-2025) and not MINE's 2022 panics. As a rule it is not reliable; as context ("the market is in a credit panic") it is honest.

## Consequence

- **No build.**
- **Possible, with the user's OK:** a descriptive context band on the Superchart (NL trend ↑/↓ · credit-panic flag). It would not be a score, filter or veto.
- **B2 can be re-asked forward.** Credit panics are rare (~2-4 per year), so a forward read needs years.
