"""BYY / SYY display rule — descriptive numbers for the tooltip (50 S&P names, 2004-26, survivor list).
In-zone P89 at bar t (zones_v2 active). Scan q = t+1..t+3:
  BYY at the first q with close[q] > high[t] and no low < low[t] on t+1..q;  SYY at the first q with close[q] < low[t] before any BYY."""
import sys; sys.path.insert(0, "research_out/protocol_v2")
import numpy as np, pandas as pd, logging; logging.disable(logging.WARNING)
from book2 import Book21
bk = Book21(first="2004-01-02", last="2026-11-20", hist="/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"); M = bk.market_excess()
E = pd.read_csv("research_out/zone_last_p89/sp50/NEXT3_EVENTS.csv"); E["j"] = bk.rows_of("sym", E.sym.astype(str).to_numpy(), E.d.to_numpy())
c, h, l = bk.c, bk.h, bk.l; sig = []; qq = []
for j, bte in zip(E.j, E.bte):
    s, q_ = "-", -1
    for k in (1, 2, 3):
        q = j + k
        if l[q] < l[j] and c[q] > h[j]: s = "-"; break
        if c[q] > h[j] and not any(l[j + i] < l[j] for i in range(1, k + 1)): s, q_ = "BYY", q; break
        if c[q] < l[j]: s, q_ = "SYY", q; break
    sig.append(s); qq.append(q_)
E["sig"] = sig; E["q"] = qq
E["exit_after"] = np.where(E.q >= 0, E.bte - (E.q - E.j), np.nan)
for s in ("BYY", "SYY", "-"):
    x = E[E.sig == s]; q = x.q.to_numpy(); ok = q >= 0
    r = {"n": len(x), "share %": round(len(x) / len(E) * 100, 1), "GOOD %": round((x.grp == "GOOD").mean() * 100, 1), "BAD_LAST %": round((x.grp == "BAD_LAST").mean() * 100, 1)}
    if ok.any():
        r["Book60 from signal (raw mean / median)"] = (round(np.nanmean(bk.R2[q[ok]]), 2), round(np.nanmedian(bk.R2[q[ok]]), 2)); r["market-excess"] = round(np.nanmean(M[q[ok]]), 2)
    r["Book60 from P89"] = round(np.nanmean(bk.R2[x.j]), 2)
    print(s, r)
z = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/zones.parquet", columns=["zone", "zl"])
