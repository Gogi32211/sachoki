# EVIDENCE_EDGE_V1 — ⚖️ evidence count on EDGE fires (2026-10-23)

Spec sealed `061057fae1359d73`, k = 1.
- **Sample:** 612,315 EDGE fire-days with `ev_n` from `data/evidence.parquet`. E is present on 99.94 % of them, so ev_n ≤ 1 means no other axis agrees.
- **Method:** same harness and control as UDN_CONFIRM_V1.

**Primary test, veto = adj(ev_n ≤ 1) − adj(ev_n ≥ 2):**
- VERIFY: **−4.37 [−6.72, −1.98]**.
- MINE: −1.13.
- VERIFY years: −4.04 / −4.89 / −3.58.
- **Verdict: PASS.**

| ev_n | MINE adj (n) | VERIFY adj [CI] (n) |
|---|---|---|
| 0-1 | −0.75 (661) | **−4.08 [−6.57, −1.49]** (776) |
| 2-3 | +0.15 (82,509) | −0.02 (108,026) |
| 4 | +0.58 (104,134) | +0.17 (129,951) |
| 5+ | +0.36 (87,288) | **+0.80 [+0.46, +1.16]** (98,970) |

Spearman: MINE 0.8, VERIFY 1.0.
- **VERIFY by price band:** $8-21 −5.8; $21-89 −1.6 (CI spans 0); $89+ −10.1.
- **Axes present vs absent on fires (VERIFY):** CONF +4.35, ANAT +1.26, QUAL +1.02, VOL −0.45; ECHO, TURN and STRUCT ≈ 0.
  - The CONF number is too large to take at face value: conf_score weights may overlap VERIFY (caveat in the spec).

## Verdict and action
- **ev_n ≤ 1 is a real veto, but rare (0.23 % of fires).** `brain/gates.py::gate_evidence` now vetoes at ev_n ≤ 1. Before this test it was report-only by design.
- 5+ stays report-only. +0.8 is descriptive and needs its own sealed test before any size bonus.
- Brain law: `law_evidence_edge_veto`.
