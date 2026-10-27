# SHOCK_ACCEPT_V1 — a positive shock rejected the next day under-performs; acceptance itself is no long edge (2026-10-27)

**Question (user-pasted proposal).** Move the target from "is this a low?" to "does the event drift?". Shock day t: close − prev close
≥ 1.5 ATR, close in the top quarter of the range, volume ≥ 2× the 20-day average. Event bar t+1 (entry open[t+2]), Book2 A2.
Seal `27d4c32527002e81`, k = 4, Protocol v2. 56k shock events 2004-20; 85 % accepted, 6 % failed.
(The first run crashed while writing RESULT.json on tuple keys in a descriptive table; the report-only fix re-ran with identical numbers.)

| test | VERIFY | MINE | years | verdict |
|---|---|---|---|---|
| A accepted shock (close[t+1] ≥ mid of t) | +0.25 | −0.05 | 9/17 | FAIL |
| **B accepted − not accepted** | **+0.99** [family bound **+0.27**] | +0.37 | **13/17** | **PASS** (study k=4; does not clear the confirmatory-ledger bound α 0.05/560) |
| C accepted with prior compression − without | +0.13 | −0.26 | 7/17 | FAIL |
| D failed shock (close[t+1] in the bottom quarter of t), short claim | **−0.94** [95 % bound OK, family no] | −0.48 | 11/17 | WEAK (n V 1,688) |

**Where B comes from.** Not from the accepted side (A ≈ 0 / +0.25) but from the rejected side: VERIFY NOACC (not failed) −0.59,
FAIL −0.94; MINE −0.38 / −0.48. It is a veto / short reading — "a strong up day that the next day gives back past its midpoint drifts
below its matched set" — the same direction as HUMP_V1 and POSTRUN H2 (failed strength) on 2021-26.

**Descriptive, not tested.** Accepted shocks ≥ 3 ATR: +0.73 VERIFY / +0.95 MINE (n 6.6k / 6.2k, medians −1.0 / −1.5); 1.5-2 ATR
−0.31 / −0.16. Failed ≥ 3 ATR −2.55 VERIFY (MINE −0.29). $89+ failed / rejected the worst in both windows.

**Consequence.** Research only; nothing goes into the Brain without the user. Candidates for one sealed HOLDOUT / forward read: the
rejection veto (B / D) and the ≥ 3 ATR accepted shock. Artifacts: `shock_accept_v1/{spec.json, run.py, run.out, RESULT.json}`.
