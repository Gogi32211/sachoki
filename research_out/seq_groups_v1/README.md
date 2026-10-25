# SEQ_GROUPS_V1 (seal 982b8a8d7da2ad26) — option B (semantic TZ groups): MINING_NULL on all four sides

12 groups from the signal_engine bar formulas (B_REV T1G/T1/T4 · B_REVw T3/T5 · B_PAUSE T9/T10 · B_CONT+ T2G/T6 · B_CONT T2 ·
B_FADE T11/T12 · S_REV Z1G/Z1/Z4 · S_REVw Z3/Z5/Z12 · S_PAUSE Z9/Z10 · S_CONT+ Z2G/Z6 · S_CONT Z2 · S_ABSORB Z11/Z7),
fixed before any outcome. Sequences G3/G4/G5, machinery identical to SEQ_LONG_V1.

| part | eligible | set | MINE | VERIFY | placebo p5 / p50 / p95 | verdict |
|---|---|---|---|---|---|---|
| standalone top 1 % | 1,909 keys (G3 442 · G4 1,081 · G5 386) | 19 | +1.65 | **−0.03** | −0.38 / −0.02 / +0.31 | MINING_NULL |
| standalone bottom 1 % | | 19 | −1.72 | **+0.24** | | MINING_NULL |
| Edge booster top 1 % | 1,512 cells | 15 | +3.24 | **+0.04** | −0.58 / +0.06 / +0.72 | MINING_NULL |
| Edge damper bottom 1 % | | 15 | −3.66 | **+0.42** | | MINING_NULL |

Rank IC MINE vs VERIFY: standalone −0.019 (G3 0.04, G4 −0.06, G5 0.02); Edge −0.022.
The semantic grouping makes 4-5 bar sequences measurable (1,081 / 386 eligible) but they carry no out-of-sample order;
both tails regress fully (the "bad" tails even end slightly positive).

Conclusion: with exact codes, coarse direction+L, gapped tokens, RSI zones, RSI-cycle points and now semantic groups,
bar-code sequences are closed. Nothing changes in the Brain.
