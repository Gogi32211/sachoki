# RANK_V1 · B — AMENDMENT_2 · 2026-11-19 · written BEFORE any B outcome is read

Parent: `research_out/RANK_V1_B_SPEC.md` (sealed 2026-09-13) and `RANK_V1_B_AMENDMENT_1.md` (2026-10-11).
B outcome reads so far: **0**. The user authorised the run on 2026-11-19 ("RANK B gaushvi").

## Why an amendment is needed

`data/opportunities.parquet` was last built on 2026-09-13, so it holds no resolved `mtm_60` for the
cohort (`sig_date > 2026-08-04`). B needs the cohort rebuilt on today's data. The builder is the
production one (`backend/build_opportunities.py` + `backend/add_mtm.py`, unchanged). The only change
is where it writes: `research_out/rank_v1_b/build_cohort.py` and `add_mtm_B.py` write to
`research_out/rank_v1_b/data/opportunities_B.parquet`, so `data/opportunities.parquet` is left
untouched.

## What changed in the candidate set since the seal (declared, not chosen)

The production setup registry (`edge_replay.SETUPS`, 120 setups) differs from the 2026-09-13 table by
these 8 names:
- **6 are renames.** A `🟡watch` suffix was added, and `family_of` maps each renamed setup to the same
  family.
- **2 🧱OB setups were taken off the board:** FailedBear🧱OB and G3→G3→RL🧱OB.
- **1 new family:** `H1-bottom` (plus `H1-bottom🌀SC`). Neither table has it, so both fall back to their
  global `g`, exactly as production resolves it.
- **🧱OB fire days were made causal** (`3df5c3ed`). Separately, the 1H dual-reclaim window was
  narrowed (`217ba7ad`, setup impact ≈ 0).

## Rules for this run

1. **Primary = the current production candidate set.** The parent spec requires production semantics,
   and this is what production serves today. Both artifacts see the identical candidate set.
2. **Pre-declared sensitivity (descriptive, NOT decision-bearing).** B is also reported with these
   removed, for both artifacts alike:
   - the `H1-bottom` family and every 🧱OB family (the families that changed since the seal);
   - the AMENDMENT_1 sensitivity: `ppr×NS` removed.

   If a sensitivity flips the verdict, that is reported as a caveat. It never replaces the verdict.
3. **Everything else is unchanged:**
   - the artifacts: OLD `332a0dd7…` and CLEAN `4c248a0b…`, both re-hashed today and identical;
   - the cohort rule, the resolution contract and the max-over-fires semantics;
   - days with ≥ 20 candidates, and the bootstrap by date;
   - the five-condition rule, and the tie rule: a tie keeps OLD.
4. **Readiness is judged by a fixed fully-resolved sub-window, not a share.** The sub-window is the
   largest `sig_date` up to which every fire is resolved, and the evaluation uses fires up to that
   date only. Later fires that happen to be resolved already (stopped early) are excluded. They would
   bias the cohort towards losers.
