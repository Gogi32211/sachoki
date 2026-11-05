---
name: data-heal
description: Diagnose and heal the data layer under the Analytics Center and the Brain (agent A2) — nightly status DEGRADED, the 1H/4H trust gate NOT PASS (Massive 502 / timeouts), a lake contract gate FAIL, a failed or slow orchestrator node, stale lake days, low RAM. Use when the 🏠 tab or the Brain heartbeat shows red, when the user says "brain fell", "brain upal", "мозг упал", "data broken", "monacemi gafuchda", or when analytics-routine hands over a health alert.
---

# data-heal (A2)

1. Diagnose:
   ```bash
   cd backend && .venv/bin/python -m analytics.cli diagnose
   ```
   It prints lake freshness, RAM, disk, contract gates, the last nightly STATUS and its skipped stages, and any known signature.
2. **Known signature: 1H/4H trust gate NOT PASS.** This happened on 2026-11-05 (Massive 502 on CNM/FBP). Heal it like this:
   - Re-run the dual writer (heavy, ~25 min). One heavy job at a time — check `memory_pressure` first:
     ```bash
     cd backend && .venv/bin/python update_intraday_db.py --dual --workers 8 > ~/Library/Logs/sachoki_heal_$(date +%Y%m%d).log 2>&1
     ```
   - On `VERDICT: PASS`, re-run exactly the stages the nightly listed as skipped. Copy each command from `update_all.sh`.
   - Then re-score the LS layer, which reads the healed volume stores but is not on the skipped list (`cd backend && nice -n 10 .venv/bin/python layer_score.py score`); otherwise Data freshness stays WARN (2026-11-05).
   - Append `=== heal end` to the log. The Brain heartbeat then shows "DEGRADED → healed".
   - At most 2 tries. Then stop and tell the user what failed.
3. **Contract FAIL in the lake** (n06_*): read `analytics_lake/contract/status_<stage>.json` (`failed` list) and run the
   **data-contract-check** skill on that input. Never force a gate.
4. **A failed node:** re-run only that node and its dependents:
   ```bash
   cd backend && .venv/bin/python -m analytics.orchestrator run --only <node>
   ```

**Forbidden:**
- Writing into the app DuckDB (read-only), and repeated backend restarts (warm-up peaks ~14 GB).
- Deleting data, or replacing credentials (`MASSIVE_API_KEY` stays in `backend/.env`).
