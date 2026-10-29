# STATE_LEVEL_FAIR_V1 — RESULT (2026-10-29) · spec SPEC.md (sealed 27563e7)

Reproduction: the external D → D+S2 1H gain is reproduced EXACTLY on all six targets (e.g. EQ_LOW +0.04311 / +0.05279, strict LH
+0.00924 / +0.00808, HL +0.00984 / +0.00892). Label check: our recomputed pivot labels and daily low/high agree 100 % with the cohort.

| target | AUC D (t1/t2) | AUC D+level | level gain | 1H gain on D (external) | **1H gain on D+level** [95 % CI t2] | remains | bar |
|---|---|---|---|---|---|---|---|
| strict LL | .946/.943 | .975/.970 | +.028/+.028 | +.0045/+.0043 | **+.0011/+.0010** [.0007,.0013] | ~24 % | FAIL |
| HL | .919/.920 | .967/.966 | +.047/+.046 | +.0098/+.0089 | **+.0009/+.0011** [.0009,.0013] | ~11 % | FAIL |
| EQ_LOW | .898/.874 | .998/.999 | +.100/+.125 | +.0431/+.0528 | **−.0093/−.0061** [−.0114,−.0021] | none (worse) | FAIL |
| strict HH | .936/.935 | .967/.966 | +.031/+.031 | +.0055/+.0055 | **+.0008/+.0013** [.0010,.0016] | ~19 % | FAIL |
| LH | .912/.916 | .966/.966 | +.054/+.049 | +.0092/+.0081 | **+.0010/+.0008** [.0004,.0012] | ~10 % | FAIL |
| EQ_HIGH | .888/.880 | .997/.999 | +.109/+.118 | +.0286/+.0342 | **+.0001/+.0000** [−.0000,.0001] | ~0 % | FAIL |

**Verdict: 0/6.** The 1H "candidates" were the missing daily level. With today's low / high vs the last confirmed pivot (known at
the close from 1D alone) in the baseline, the EQ candidates vanish (EQ_LOW turns negative: extra features overfit a class that the
level already identifies at AUC 0.998), and the strict-class 1H gains shrink to +0.001 (10-25 % of the reported size) — positive
every year, but a tenth of the +0.01 bar. The cheap 1D level feature alone adds +0.03…+0.12 AUC, 5-20× what 1H ever added.
Recognition only; no trading claim; V1 untouched; nothing written into the external folder.
