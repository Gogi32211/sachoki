"""Post-hoc: the L46→L34 cluster on the Z4→T9→T2G skeleton (any line5 / RSI) vs the rest of the skeleton — descriptive."""
import os
__file__ = os.path.abspath(__file__)
src = open(os.path.join(os.path.dirname(__file__), "ci.py")).read()
exec(src.split('res["filter_cells_n_ge_100"]')[0].replace("json.dump", "pass  #"))
G = P2[(P2.l2 == "L46") & (P2.l1 == "L34")]
for nm, g in (("Z4.L46->T9.L34->T2G any l5/RSI", G), ("rest of Z4->T9->T2G", P2[~((P2.l2 == "L46") & (P2.l1 == "L34"))])):
    y = g.date.str[:4]
    print(nm, "n", len(g), "days", g.date.nunique(), "win", round((g.R2 > 0).mean() * 100, 1), "A2", round(g.A2.mean(), 2), "med R2", round(g.R2.median(), 2),
          "eras", {e: (int(((y >= lo) & (y <= hi)).sum()), round(g.A2[(y >= lo) & (y <= hi)].mean(), 2)) for e, lo, hi in (("04-12", "2004", "2012"), ("13-21", "2013", "2021"), ("22-26", "2022", "2026"))},
          "yrs+", f"{int((g.groupby(y).A2.mean() > 0).sum())}/{y.nunique()}", "w/o top5", round(g.A2.drop(g.A2.nlargest(5).index).mean(), 2))
