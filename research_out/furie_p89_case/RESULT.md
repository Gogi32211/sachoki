# ↑↑↑↑ + P89 on one bar — descriptive (NOT sealed), 2026-11-07

User: "↑↑↑↑ + p89 am signalebis ertoblioba gamianalize ert barze". P89 = open < EMA89 < close (combo_engine preup89).
Book21 A2 (60-bar book exit, excess vs date × band × ATR q), day-mean, windows of FURIE_ALIGN4_V1. Script: case.py.

| arm | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 |
|---|---|---|---|
| all eligible | −0.16 | +0.11 | +0.01 |
| **↑↑↑↑ + P89** (n 20k/23k/14k) | **−0.42** | **−0.98** | **−0.48** |
| P89 without ↑↑↑↑ | −0.18 | −0.03 | −0.01 |
| ↑↑↑↑ without P89 | −0.48 | −0.04 | −0.21 |
| joint − same-day P89-only | −0.32 | −0.87 | −0.50 |

- Joint below P89-only in 17/23 years; joint itself negative 17/23 (positive 2005, 2011, 2012, 2015, 2022, 2026). 2020 −3.5.
- All price bands negative (except <$21 HOLDOUT mean +0.2, median −4.9). Only SPY↑ calm MINE positive (+0.21).
- Dynamics: 61 % became ↑↑↑↑ on the cross bar itself; t+3 still ↑↑↑↑ 35 %, 38 % back under EMA89 by t+5.
- Overlap: 15 % of P89 bars are ↑↑↑↑; 3 % of ↑↑↑↑ bars are P89.
- Reading: fade-strength / chase again — a sharp run through EMA89 with every curve already up. Since all windows were
  looked at, any veto use can only be a FORWARD candidate, not a sealed historical test.
