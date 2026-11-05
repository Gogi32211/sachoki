---
name: discovery-batch
description: Run the Analytics Center discovery engine (agent A4) — miners A (beam over atoms), B (LightGBM leaves → rules), C (ordered pairs) on rolling purged folds 2004-22, the N4.5 replication gate (replication, cyclic-shift placebo, A_idio, leave-one-out, bands, junk/winsorised, Romano-Wolf + FDR + PBO) and the shuffled-outcome negative control. Use when the user asks to "find new combinations / vetoes", "run discovery", "aghmochena", "найди комбинации", or for the weekly batch; then hand survivors to candidate-audit.
---

# discovery-batch (A4)

1. One heavy job at a time on 16 GB: check `memory_pressure` and that no other 20-year job runs.
2. Run the batch and its shuffled control. `small` takes ~3 min, `full` ~15 min (the Saturday node runs `full`):
   ```bash
   cd backend && .venv/bin/python -m analytics.cli discover --budget small
   ```
3. Read the funnel. Real vs shuffled is the sanity check: the shuffled run must give `g1 ≈ 0`, `rw_n = 0` and `SPA p` ≥ 0.1.
   If it does not, the gate is broken. Stop and report.
4. Survivors are listed in ⛏ აღმოჩენები and in `analytics_lake/discovery/<batch>/candidates.parquet` (`survivor`).
   Hand each one to **candidate-audit**.

**Forbidden:**
- Ever reading 2023-26 here. The HOLDOUT is masked in `discovery.Lab` — do not unmask it.
- Changing the gate thresholds after seeing a batch. Gate changes need the user's ✅, and the batch is then re-run.
- Calling a candidate an edge. Survivors are only candidates until a sealed HOLDOUT read and a forward period.
