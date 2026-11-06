# BL_U4_SURV_V1 — VOID (premise false, no outcome computed)
The holdout assumed the 888 names of the survivor DB (2022-26) were never in the analytics lake. They are: every one of the
617,101 surv rows is also in analytics_lake/bars_1d.parquet (the lake is built on prod ∪ surv; e.g. PBR.A / NIU / QFIN have all
1,210 sessions there). The unseen-rows filter therefore left 0 eligible rows and nothing was measured.
Consequence: there is no unseen historical data left for BL→U4 ∧ ATR q5 — the only independent read is forward (BL_U4_FWD_V1).
