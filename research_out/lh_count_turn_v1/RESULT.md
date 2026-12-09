# LH_COUNT_TURN_V1 — after how many lower highs does the turn (LL → HL1 → HL2) come? (descriptive, 2026-12-09)

**Verdict: NULL / memoryless.** The raw hazard rises with the LH count (the pre-registered contrast passed), but the rise is
mechanical: an HL1 needs an LL first, and the share of LHk states where an LL has already printed climbs from 47 % (LH1) to
75 % (LH3+). Holding that state fixed, the number of lower highs does not change the chance of the turn.

Data: Book21 20-year stitched 1D frame (2004-01-02 … 2026-10-28), swing pivots = the app's chips (3-3, known on pivot + 3;
parity 60/60 tickers exact), states on liquid-500 rows (full eligible universe in RESULT.json, same picture). 6.97 M swing events.

| | LH1 | LH2 | LH3 | LH4+ | LH1 − LH3+ |
|---|---|---|---|---|---|
| B: P(HL1 before the next LH), raw | 44.0 % (67,394) | 51.2 % | 52.3 % | 53.4 % | **−8.8** (eras −9.3/−8.5/−8.7, bands −8.4/−8.7/−8.9, 23/23 yrs) |
| share of states where an LL already printed | 47.5 % | 69.6 % | 75.1 % | 76.0 % | ← the cause |
| E: same hazard, LL-state only | 62.9 % | 60.9 % | 59.9 % | 61.0 % | **+2.5** (reversed) |

| D: after an LL with K lower highs since the last HH | K=0 | K=1 | K=2 | K=3 | K=4+ | K1 − K3+ |
|---|---|---|---|---|---|---|
| P(next non-equal low is an HL = HL1) | 54.6 % (49,891) | 55.9 % | 56.9 % | 56.4 % | 57.5 % | **−1.0** (eras −1.4/+1.1/−4.1, bands −0.9/−0.6/−1.6, 12/23 yrs) |

Other facts:
- **A — LH count at the moment HL1 is confirmed:** 0 LH 49.8 % · 1 LH 24.6 % · 2 LH 13.8 % · 3 LH 6.5 % · 4+ 5.3 % (n 69,290). Roughly
  halving per step = a constant hazard (geometric), i.e. memoryless.
- **C — HL1 → HL2** (next non-equal low higher again, before an LL): 54.3 % overall; K=0 53.9 → K=4+ 56.4 (+2.5, small).
- First event after LHk: HL1 25-33 %, HH 31-37 %, the next LH 35-38 %. HL1, when it comes, arrives a median 7-9 bars later.
- Control D/E were added after seeing B and before reporting; they can only weaken the claim.

No returns were measured. Nothing changes in the app; the HL1/HL2 · LH1/LH2 numbering stays as description.
Files: run.py, run.out, RESULT.json.
