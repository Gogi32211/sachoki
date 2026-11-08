# FWD_V3_PACK_V1 — sealed 2026-11-08 (Protocol v3, forward only)

**Question.** Do the five v3 re-read candidates beat the same-day market over the next 20 bars, on data that did not exist when they were chosen (signals from 2026-11-09)?

**Arms** (definitions frozen in this folder):
- **A:** Zone-Retest (EDGEP:ZRT) in a 📦 BOX's lower third.
- **B:** the first close in a BOX's lower third.
- **C:** 🏛 TR spring after a rise.
- **D:** CTX BCT.
- **E:** CTX LDP.
- **POOLED:** the union of A-E.

**Measure.**
- R = 20-bar raw % (next open → close of bar 20).
- M = R − the same-day mean of all eligible lake bars.

**Tests.**
- H1: POOLED M > 0 (α 0.05).
- H2-H6: each arm M > 0 (α 0.01, sign checks).

**Bar.**
- **CONFIRMED:** M ≥ +0.19, block bound > 0, ≥ 100 event days.
- **WEAK:** M ≥ +0.095.
- Else **NULL**.

**Reads.**
- **Interim:** signals to 2027-10-15, read ≥ 2027-11-15. Direction only; POOLED ≤ 0 → STOP.
- **Final:** signals to 2028-10-13, read ≥ 2028-11-13.
- Each read happens once.

**Power.**
- POOLED MDE: 1.15 pp at 1 year, 0.82 at 2 years.
- Arms: 1.6-3.3 at 1 year.
- This is a sign check unless the true effect is ≥ ~0.6.

**Brain.** Nothing changes before the final read and the user's ✅.
