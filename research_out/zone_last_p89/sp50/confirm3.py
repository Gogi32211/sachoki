import sys; sys.path.insert(0, "research_out/protocol_v2")
import numpy as np, pandas as pd, logging; logging.disable(logging.WARNING)
from book2 import Book21
bk = Book21(first="2004-01-02", last="2026-11-20", hist="/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"); M = bk.market_excess()
E = pd.read_csv("research_out/zone_last_p89/sp50/NEXT3_EVENTS.csv")
j = bk.rows_of("sym", E.sym.astype(str).to_numpy(), E.d.to_numpy()); E["j"] = j
c, h, l = bk.c, bk.h, bk.l
und = np.array([any(l[x + k] < l[x] for k in (1, 2, 3)) for x in j]); abv = np.array([any(c[x + k] > h[x] for k in (1, 2, 3)) for x in j])
E["C"] = abv & ~und
E["R_t3"] = bk.R2[j + 3]; E["M_t3"] = M[j + 3]; E["R_t0"] = bk.R2[j]; E["M_t0"] = M[j]
E["good"] = E.grp == "GOOD"
print("share GOOD | confirm", round(E[E.C].good.mean() * 100, 1), "n", int(E.C.sum()), "| GOOD | no confirm", round(E[~E.C].good.mean() * 100, 1), "n", int((~E.C).sum()))
print("share BAD_LAST | confirm", round((E[E.C].grp == "BAD_LAST").mean() * 100, 1), "| no confirm", round((E[~E.C].grp == "BAD_LAST").mean() * 100, 1))
for nm, m in (("confirm (enter t+4 open)", E.C), ("no confirm", ~E.C), ("all in-zone P89 (enter t+1)", E.C | ~E.C)):
    x = E[m]; col = "R_t3" if nm != "all in-zone P89 (enter t+1)" else "R_t0"; mc = "M_t3" if col == "R_t3" else "M_t0"
    print(f"{nm:30s} n {int(m.sum()):5d}  Book60 raw mean {x[col].mean():+.2f} median {x[col].median():+.2f}  market-excess {x[mc].mean():+.2f}  hit {(x[col] > 0).mean() * 100:.0f}%")
print("P89-entry (t+1) for the confirmed ones:", round(E[E.C].R_t0.mean(), 2), "| for the unconfirmed:", round(E[~E.C].R_t0.mean(), 2))
