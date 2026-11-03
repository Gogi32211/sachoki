# SEQ_V4U_V2: 2- and 3-bar orders of the unique V4 signals, with the measurement corrected (sealed 2026-11-03, k = 2)

**Why V2.** SEQ_V4U_V1 (seal 7ee0621dfdddbb18) met its bar, but every large effect came from composition:
- **DN top:** names with a median ATR of 17-70 % per day.
- **UP top:** a collapsed last-key control; the sequences' own medians were negative.
- **DIST-TR → Edge:** 16-33 % ended series.

V2 re-mines the same 2021-26 data. Only the measurement changes, and the corrections come from V1's artefact classes, not from
any sequence's result.

**Unchanged from V1:**
- the keys: event keys only, twins folded;
- the sequence definitions: S2 = A(t-1) → B(t), S3 = A(t-2) → B(t-1) → C(t);
- the windows: MINE 2021-07..2023-12, VERIFY 2024-01..2026-07, purged;
- eligibility: n ≥ 300 / 100;
- top / bottom 1 % against 2,000 random selections.

**Changed:**
1. **Universe.** The event bar needs ATR14 / close ≤ 10 %, and the series must not end inside the 60-bar horizon. This applies to
   sequences and controls alike.
2. **A2w.** A2 is clipped to the window's 1st / 99th percentile.
3. **Control.** The last key's mean A2w in the same ATR decile. delta = mean(A2w − CM[last key, decile]).
4. **Per-sequence bar.** All five must hold:
   - VERIFY delta ≥ +0.5 (UP) or ≤ −0.5 (DN);
   - a day-clustered bound beyond 0 at α = 0.05 / (2 × selected);
   - the MINE sign matches;
   - the VERIFY **median** of (A2w − control) is on the claimed side;
   - the sequence's **own** mean A2w is on the claimed side.

**Label.** FORWARD_CANDIDATE at best. The keys exist only from 2021.

**Descriptive.**
- The rank IC between MINE and VERIFY deltas.
- What the cap and the ended-series rule removed.
- The ATR% and bands of the selected sets, and the recurring keys.
- What became of V1's passing sequences.
