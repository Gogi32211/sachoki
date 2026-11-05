---
name: brain-proposal
description: Turn a forward-confirmed sealed Analytics result into a Brain proposal with its evidence pack (agent A9) — spec seal, verdict, forward read — queued in brain/proposals_queue.json for the user's ✅; never changes the Brain itself. Use when a forward read (S2D_RALLY_FWD, RS_DR_DEFAULT_FWD, …) comes back CONFIRMED / SUPPORTED, or the user asks "propose this to the Brain", "brainshi chavrtot", "предложи в брейн".
---

# brain-proposal (A9)

```bash
cd backend && .venv/bin/python -m analytics.cli package research_out/<study_dir>            # build + show the evidence pack
cd backend && .venv/bin/python -m analytics.cli package research_out/<study_dir> --submit   # queue it (forward-confirmed only)
```

Rules:
- **Only a FORWARD study** (name contains FWD) with a CONFIRMED / SUPPORTED / PASS verdict can be submitted. The script
  refuses otherwise.
- **Submitting only queues a proposal.** The Brain applies it after the user approves it (`brain.loopclose.decide`). Ask the
  user in Georgian with the pack:
  - the seal;
  - the HOLDOUT and forward numbers;
  - what changes (gate, size).
- A NULL forward read means the proposal to REMOVE the gate. That also goes to the user for ✅.
