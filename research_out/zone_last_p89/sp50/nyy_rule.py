"""NYY descriptive (50 S&P names 2004-26, survivor list): the module's BYY / SYY / NYY on Book21 bars of the 50 names; for each chip
Book60 from the chip bar, and for NYY the next chip on the same ticker within 5 bars (NYY→BYY / NYY→SYY / nothing)."""
import sys, json; sys.path[:0] = ["backend", "research_out/protocol_v2"]
import numpy as np, pandas as pd, logging; logging.disable(logging.WARNING)
from zone_p89_yy import signals
from book2 import Book21
bk = Book21(first="2004-01-02", last="2026-11-20", hist="/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"); M = bk.market_excess()
pick = json.load(open("research_out/zone_last_p89/sp50/SP50_META.json"))["tickers"]; SYM = bk.B["sym"].to_numpy()
rows = []
for sym in pick:
    r = np.flatnonzero(SYM == sym)
    if len(r) < 250: continue
    sg = signals(bk.o[r], bk.h[r], bk.l[r], bk.c[r])
    for q, lst in sg.items():
        for s, k, t in lst:
            rows.append((sym, int(r[q]), s, int(r[t])))
E = pd.DataFrame(rows, columns=["sym", "row", "chip", "p89row"]).sort_values(["sym", "row"]).reset_index(drop=True)
E = E[bk.D[E.row] >= "2004-06-01"]
E["R60"] = bk.R2[E.row]; E["M"] = M[E.row]; E["R60_p89"] = bk.R2[E.p89row]
nxt = []
for sym, g in E.groupby("sym"):
    rr = g.row.to_numpy(); cc = g.chip.to_numpy()
    for i in range(len(g)):
        j = i + 1; out = "—"
        while j < len(g) and rr[j] - rr[i] <= 5:
            if rr[j] > rr[i]: out = cc[j]; break
            j += 1
        nxt.append(out)
E["next5"] = nxt
for ch in ("BYY", "SYY", "NYY"):
    x = E[E.chip == ch]
    print(ch, "n", len(x), "| Book60 from chip mean", round(x.R60.mean(), 2), "median", round(x.R60.median(), 2), "M", round(x.M.mean(), 2), "| from its P89", round(x.R60_p89.mean(), 2))
x = E[E.chip == "NYY"]
print("NYY → next chip ≤5 bars:", x.next5.value_counts().to_dict())
for nx in ("BYY", "SYY", "NYY", "—"):
    y = x[x.next5 == nx]
    if len(y): print(f"  NYY→{nx}: n {len(y)}  Book60 from NYY {y.R60.mean():+.2f} (median {y.R60.median():+.2f})")
