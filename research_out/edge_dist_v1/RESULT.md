# EDGE_DIST_V1 — 2/2 SUPPORTED formally; in practice the same as the live 📌 PINNED veto (seal ab63638fa84faa25, k = 2)

2004-01..2021-09 (an out-of-sample 18 years; the idea came from 2021-26). Book21 A2 with ended series kept. Side −1.

| test | n | mean | MINE (first test) | VERIFY | block / day bound | years − | max yr share | days / tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|
| H1 Edge fire after DIST-TR vs the same day's other Edge fires | 19,073 | **−0.77** | −0.30 | −1.17 | −0.04 / −0.59 | 13/18 | 0.17 | 3,996 / 1,724 | SUPPORTED |
| H2 any bar after DIST-TR (A2) | 66,177 | **−0.76** | −0.34 | −1.13 | −0.11 / −0.62 | 13/18 | 0.14 | 4,298 / 2,500 | SUPPORTED |

Descriptive (RESULT.json):
- In the arm, the median is −1.42, the median ATR is **0.54 % per day**, and **62 % of events are in series that end within 60 bars**
  (deal targets). Without the ended series: −1.15 / median −1.69.
- **HOLDOUT 2021-26:** the mean is −8.2, the median only −2.0, and 31 % are ended series. This is the window the idea came from.

**Post-hoc audits.** These are descriptive and do not change the sealed verdict.
- **Same ATR** (AUDIT_LOWATR.json, against non-DIST bars in the same 0.1 % ATR bin):
  - H1 −0.11 (median −0.77); H2 −0.26.
  - Below 1 % ATR: DIST −0.73 vs non-DIST −0.74. Ultra-low ATR is most of the effect.
  - The rest comes from ended series: at ATR 1-2 %, 56 % of the DIST bars are ended series.
- **Overlap with the LIVE 📌 gate_pinned** (AUDIT_PINNED.json; 20-close range ≤ 3 % and ATR ≤ 1.5 %):
  - **86.5 % of the arm is already PINNED.**
  - DIST without PINNED: −0.20 (9/18 years).
  - DIST ∩ PINNED: −0.87 (12/18).
  - PINNED without DIST: −0.19 (8/18).
  - Across 20 years, the live pinned veto is worth ≈ −0.35 overall. Its 2021-26 note (−3.5) was an era magnitude.

**Reading.**
- DIST-TR before an Edge fire is a real negative, but it is the pinned / deal-target mechanism that the Brain already vetoes
  (gate_pinned since 2026-10-25).
- A separate DIST gate would add ≈ 0.1-0.2 pp on 0.1 % of fires.
- Nothing was changed in the Brain. The PINNED_FWD_V1 read stays on 2027-10-01.
