# SHOCK_FAILURE_REPLICATION_V1 — the failed-shock finding does not repeat on 2021-26: 0/3 (2026-10-27)

Out-of-era replication (NOT independent confirmation: production universe 2021-10-04 .. 2026-07-20, survivorship-biased, already
used by other studies). Seal `2030f33bbdb8e90c`, k = 3. Same shock definition as SHOCK_ACCEPT_V1; A2 = full-opportunity excess with trail_v2.
13,325 shock events; 2,371 rejected (close[t+1] < mid); 3,668 ≥ 3 ATR accepted.

| test | claim | 2021-26 | years with the claimed sign 2022-26 | verdict |
|---|---|---|---|---|
| H1 rejected shock | ≤ −0.5 | **−0.16** (95 % upper bound +0.68) | 2/5 (2023 −2.36, 2026 −2.30; 2025 +1.65) | FAIL |
| H2 ≥ 3 ATR accepted (post-hoc from V1) | ≥ +0.5 | **−0.14** | 2/5 | FAIL |
| H3 Edge-board fires ≤ 5 bars after a rejected shock − same setups without (28 setups, 2,408 fires on) | ≤ −0.5 | **+1.06** (the wrong way) | 2/5 (2025 +3.72) | FAIL |

Descriptive: HARD failure (bottom-quarter close) −0.63 (n 980, median −15 %); rejected by band $21-89 +0.37 / $8-21 −0.76 / $89+ −0.48.
H3 per setup swings ±3-8 pp on 50-350 fires (noise).

**Reading.** SHOCK_ACCEPT_V1's B (+0.99 VERIFY, +0.37 MINE on 2004-20) does not carry into 2021-26: the rejected shock is −0.16, the
extreme accepted shock is −0.14, and Edge fires after a rejected shock do better, not worse. Together with B not clearing the
confirmatory ledger, the failed-shock veto is **not supported**; nothing goes to the Brain. The only consistent fragment is the hard
failure (−0.48 MINE, −0.94 VERIFY, −0.63 here; each small n), too thin for a veto. Artifacts: `shock_failure_repl_v1/{spec.json, run.py, run.out, RESULT.json}`.
