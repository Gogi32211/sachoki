# Z7_SLIDE_VETO_V1 — sealed 2026-11-03 (Protocol v2.1)

**Origin:** LL_TO_HL (2021-26, descriptive): an LL that ends a quiet slide of Z7 bars with L2/L4 volume codes is followed by another
LL 83-94 % of the time. User: seal as a "don't buy yet" veto, test on 20 years.

**RUN bar t:** bars t-2, t-1, t all Z7 with L2 or L4. Pivots: Williams 3-3 on Book21 high/low, production rule (classify_swings).

| Test | Event | Trade | Side |
|---|---|---|---|
| H1 | LL pivot bar p that is a RUN bar | Book21 row p+3 (pivot confirmed, entry next open) | − |
| H2 | first RUN bar t of a run (real time, no pivot needed) | Book21 row t | − |

k = 2, α = 0.05/2. First test: MINE mean A2 > −0.25 → STOP. Verdict: verdict_v2 side −.
Windows: MINE 2004-12, VERIFY 2013-21 (purged), HOLDOUT 2022-26 descriptive (the idea came from 2021-26).
Descriptive: next-low-is-HL share (mechanism), H1 vs other confirmed LLs, bands, median/win.
