# UDN_CONFIRM_V1 — U / DN marks as long confirmation and veto (2026-10-23)

Spec sealed `b12ef07fa9e0db4a`, k = 4, CI level 98.75 %.
- **Sample:** 612,315 EDGE fire-days and 172,677 ▽△ rev+RS anchors.
- **Universe:** liquid names, 2021-10-04..2026-07-20.
- **Exit:** the book exit, measured against an ATR-matched control.
- **Windows:** MINE ≤ 2023 · VERIFY 2024-26.
- Harness: `udn_confirm_v1/common.py`.

| test | MINE | VERIFY (98.75 % CI) | VERIFY years | verdict |
|---|---|---|---|---|
| A1 EDGE with U in t-2..t vs without | −0.27 | +0.40 [+0.03, +0.74] | −0.06 / +0.50 / +0.94 | **FAIL** (sign flips) |
| A2 EDGE: wait for the first U in t+1..t+5 vs enter now (paired) | −1.67 | **−1.56 [−1.93, −1.14]** | −1.70 / −1.31 / −1.74 | **PASS, negative** |
| A3 ▽△ rev+RS: wait for U vs now (paired) | −1.26 | **−0.92 [−1.44, −0.39]** | −1.00 / −0.87 / −0.90 | **PASS, negative** |
| B1 EDGE with DN in t-2..t vs without (veto?) | −0.09 | +0.33 [−0.03, +0.67] | +0.08 / +0.40 / +0.63 | **FAIL** (not a veto) |

## What it means
- **Waiting for a U is expensive.** A U arrives within 5 bars on 32 % of EDGE fires.
  - Those fires are the good ones: entering now gives +2.16 in VERIFY.
  - Waiting for the U leaves only +0.57, so the U arrives after the move has started.
  - Fires with no U lose (−0.67 in VERIFY). That is hindsight, not a rule you can trade.
- **A U on the signal day does not confirm, and a DN does not veto.** If anything, DN on a fire is mildly positive in 2024-26, because a bearish EMA cross at a fire is part of the shakeout.
- **Descriptive, on all liquid bars (book adj, VERIFY):**
  - Deep U7-U9: +2.13 / +1.13 / +1.55. Shallow U1-U2: −0.73 / −0.59.
  - DN4-DN5: −0.41 / −0.54. DN1-DN3: +0.50..+0.93.
  - Not tested; BOOK_AUDIT_V2 found the U7-9 effect candle-carried.

## Verdict
Do not wait for U and do not veto on DN. Nothing built. Brain law `law_udn_wait_costs`.
