# VETO_C1C3_FWD_V1 — sealed forward test of two vetoes (2026-11-30)

**Origin.** Discovery batch 20261128_0532 had 3 survivors. The audit is in `research_out/discovery_audit_20261128/AUDIT.md`.
- C1 is new.
- C3 is a broader form of the bear-rally suppressor.
- The audit saw 2004-26, so only forward data is clean.

**Arms.** Code: `arms.py`. Its sha256 and read.py's are in spec.json and are asserted at read time.

| Arm | Definition |
|---|---|
| C1 | `T|v2|BUY` ∧ ¬`wyc_phase:MARKUP` ∧ ¬`v4:_ph_s3d`. A v2 BUY outside MARKUP that is not S3D. |
| C3 | `v4:_lt_ema200` ∧ `P:rsi` ∈ {3,4}. Close below EMA200 with RSI in the top two quintiles. The quintiles were cut on 2004-12. |

**Measure (Protocol v3).**
- PRIMARY is **h20**: entry at the next open, exit at the close 20 bars later (lake `R_h20`).
- The verdict uses M = R − the same-day mean of all eligible bars.
- Raw and A2 are shown. Book60 M / A2 are descriptive.

**Windows.**
- Fire days 2026-12-01 → 2028-11-30, split into two 12-month halves.
- Interim on or after 2028-01-10: the first half, descriptive, no verdict.
- **Final read ONCE on or after 2029-01-08.**

**Tests.**
- k = 2, α = 0.025 one-sided.
- Block bound: stationary block bootstrap, mean block 20 days.
- First test STOP: M ≥ 0 means NULL.

**Bar (per arm).**
- **SUPPORTED:** M ≤ −0.19 pp, block bound < 0, ≥ 200 days, ≥ 100 tickers, and both halves with M < 0.
- **WEAK:** M ≤ −0.095 and day bound < 0.
- **NULL:** anything else.

**Power (POWER.json, user choice).**
- If the true effect is −1.0, P(SUPPORTED) is 0.37 for C1 and 0.58 for C3. The Book60 alternative was 0.19 / 0.43.
- **A NULL does not show the veto fails.**

**Snapshot.** Node N6.4 writes each night's fires to `snap/`. The writes are append-only and hash-chained, and a broken chain stops the node. Snapshot vs recompute is reported as descriptive.

**Decision.**
- SUPPORTED → a Brain proposal for the user's ✅.
- Nothing changes automatically, and nothing live changed.

**Seen history (context only).**

| Arm | Book60 A2 | h20 |
|---|---|---|
| C1 | −1.25 | −0.89 |
| C3 | −1.15 | −0.72 |

- Dry run of read.py on 2025-01..10: C1 M −0.73, C3 −1.31.
