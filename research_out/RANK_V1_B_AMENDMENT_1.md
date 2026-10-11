# RANK_V1 · B — AMENDMENT_1 · 2026-10-11 · written BEFORE any B outcome is read

Parent: `research_out/RANK_V1_B_SPEC.md` (sealed 2026-09-13, sha256 `4c30030454e7f3e4…`).
B outcome reads so far: **0**. The cohort has not been censused (first maturity 2026-10-29).

## What changed in the data, and why

On 2026-10-11 the PP+RTV signal (`pb_pp_rtv`) was found to read the future. It was stamped on a
Williams 3-3 pivot bar, which is only knowable 3 bars later, so every historical PP+RTV bar was a
pivot (100 % vs a 20 % base rate). It was fixed to fire on the confirmation bar (t+3) in code and in
every DB (commits `67f04f0`, `1e62d2e`). Memory: `feedback-pivot-stamp-lookahead`.

PP+RTV enters RANK_V1 only through the edge family **ppr×NS**. That family is about 0.5 % of fires. It
was demoted to 🟡watch (`023075c`), but it still fires and still carries the family key `ppr×NS`.

The same audit removed a swing-label bonus from ULTRA and TURBO (`b4732b9`) and dropped 85 PP+RTV
CONF cells. **Neither touches RANK_V1:** the served A table reads only family × RSI band × conso ×
RS-intact × price band.

## What this amendment fixes in place

1. **The cohort is built from the corrected DB.** When B runs, its opportunity rows (`sig_date >
   2026-08-04`) are simulated from the post-fix database. ppr×NS fires therefore sit where a live
   trader could have taken them, on the confirmation bar. This makes B more honest, not less. Both
   artifacts see the identical candidate set, as the parent spec requires.
2. **Nothing else changes.** Unchanged items:
   - the candidates: OLD `332a0dd7…`, CLEAN `4c248a0b…`, both re-hashed today and identical, with
     no refit and no edit;
   - the cohort rule, the resolution contract and the production semantics;
   - the primary metrics and the five-condition decision rule;
   - the tie rule: a tie keeps OLD.
3. **Pre-declared sensitivity (descriptive, NOT decision-bearing).** B is also reported with the
   ppr×NS family removed from the candidate set, for both artifacts alike. The verdict comes only from
   the primary comparison. The sensitivity shows whether a 0.5 % family changes the reading. If it
   flips the verdict, that is reported as a caveat. It never replaces the verdict.

## Known, accepted, not repaired here

OLD and CLEAN were fitted on outcome tables built before the fix. Their ppr×NS cell estimates came
from lookahead fires, and both are affected alike. Repairing that is a refit, which is exactly what B
is not allowed to do. A refit on corrected labels is separate work, after B is read.

The original RANK_V1 family seal (`SEAL.json`, 2026-09-07) records code hashes for `ultra_score` and
`edge_replay`, and both changed today. That family's outcome was read on 2026-09-07 and is closed. The
served A table never read `ultra_score`.
