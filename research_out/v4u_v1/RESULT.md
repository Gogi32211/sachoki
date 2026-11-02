# V4U_V1 — 0/3 candidates, all NO_WORSE: removing repeated votes neither helps nor hurts V4's ordering (seal 7c12de50b50f882c, k = 3)

**Sample.** Book21 A2, 2,468,740 eligible bars, 1,167 days (≥ 30 bars per day), 4,290 tickers, 2021-07..2026-07 (purged).

| test | Δ mean | A 2021-23 | B 2024-26 | block bound | day bound | days Δ>0 | first test (A ΔIC) | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 IC(V4-U) − IC(V4) | −0.0012 | +0.0008 | −0.0030 | −0.0032 | −0.0018 | 42 % | +0.0008 → STOP | NO_WORSE |
| H2 IC(UF) − IC(V4) | +0.0007 | +0.0014 | −0.0000 | −0.0005 | +0.0001 | 53 % | +0.0014 → STOP | NO_WORSE |
| H3 top-decile A2(V4-U) − (V4), pp | −0.022 | −0.012 | −0.031 | −0.083 | −0.068 | 49 % | — → STOP | NO_WORSE |

**Each score's own IC** (descriptive):

| score | all | A | B | 2021 | 2022 | 2023 | 2024 | 2025 | 2026 | top decile − day mean |
|---|---|---|---|---|---|---|---|---|---|---|
| V4 | 0.023 | 0.001 | 0.044 | −0.011 | −0.007 | 0.020 | 0.042 | 0.041 | 0.055 | +0.43 pp |
| V4-U | 0.022 | 0.002 | 0.041 | −0.008 | −0.005 | 0.018 | 0.039 | 0.038 | 0.051 | +0.41 pp |
| UF | 0.024 | 0.002 | 0.044 | −0.008 | −0.006 | 0.020 | 0.042 | 0.042 | 0.054 | +0.47 pp |

**Reading.**
- The repeated votes scale the score but do not reorder bars. All three scores rank alike, in every price band.
- V4's own ordering is an era effect: about 0 in 2021-23 and +0.04 in 2024-26.
- The V4 weights were set in 2026-09/10, after the user looked at recent charts. The B-window IC is therefore not out of sample; only A is clean, and A ≈ 0.

**Decision it feeds.** The display choice between V4 and V4-U is free, because both rank the same. V4-U counts each fact once. No score from this family is a validated ranker.
