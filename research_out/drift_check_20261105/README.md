# Drift check 2026-11-05 — the 5 🟡 weakening setups (descriptive, not a sealed study)

Question (user): are coil_floor, d_l1_reversal, engulf_absorb_rev, gem1_capbounce, l34cont really decaying?
Method: each setup's BRAIN_DRIFT_V1 post-anchor mean (adj_20, reports/brain_daily/drift.json) placed in the distribution of
its OWN pre-anchor history — means of every run of the same number of consecutive fire-days (lake A_h20: hist EDGE atom
2004 → 2021-09, prod EDGEP code after; gem1 has only 2021-26). `check.py` → `out.txt`.

| setup | post mean (days) | own-history percentile | read |
|---|---|---|---|
| coil_floor | −0.34 (53) | 24 % | ordinary bad stretch (1 in 4 windows is this bad) |
| d_l1_reversal | −0.88 (60) | 18 % | ordinary; its 20-year h20 mean is ≈ 0 anyway |
| l34cont | −0.86 (21) | 30 % | ordinary |
| engulf_absorb_rev | −1.48 (48) | **4.3 %** | unusual, watch tier |
| gem1_capbounce | −2.20 (22) | **5.1 %** | unusual, thin history (197 fire-days, 2021-26) |

Chance: the 🟡 rule (post mean < the setup's own 25th-percentile quarter) flags ~25 % of setups by construction; 5 of 24
evaluable setups = 21 %. Below the 5th percentile: 1.2 of 24 expected by chance, 2 seen (P ≈ 0.34). No evidence of a
real decay; 🔴 broken needs two consecutive bad quarters — the first read of 2026-Q4 settles engulf and gem1.
