"""BADPRINT_AUDIT_V1 — production DB bad prints (same rule as hbook amendment A1: open < 0.5·min(prev close, close) or
open > 2·max(…), or low < 0.5·min(…), or high > 2·max(…)). Lists them, then measures how much excluding events whose bars
t..t+61 contain one moves each board setup's Book.adj (common.py) on MINE / VERIFY."""
import os, sys, json
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1")); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging, warnings; logging.disable(logging.WARNING); warnings.filterwarnings("ignore")
from common import Book, window, MINE, VERIFY, edge_fires
Bk = Book(seed=20261026); n = Bk.n; tk = Bk.tk
same = np.r_[False, tk[1:] == tk[:-1]]; pc = np.r_[np.nan, Bk.c[:-1]]; pc[~same] = np.nan
lo, hi = np.fmin(pc, Bk.c), np.fmax(pc, Bk.c)
bad = same & ((Bk.o < 0.5 * lo) | (Bk.o > 2 * hi) | (Bk.l < 0.5 * lo) | (Bk.h > 2 * hi))
cs = np.r_[0, np.cumsum(bad)]; j1 = np.minimum(np.arange(n) + 62, Bk.ends_of); badwin = (cs[j1] - cs[np.arange(n)]) > 0
L = pd.DataFrame({"ticker": tk[bad], "d": Bk.D[bad], "o": Bk.o[bad], "h": Bk.h[bad], "l": Bk.l[bad], "c": Bk.c[bad], "prev_c": pc[bad]})
L.to_csv(f"{H}/bad_prints.csv", index=False)
print("bad prints in the Book frame", int(bad.sum()), "| eligible events touched", int((Bk.ok & badwin).sum()), "of", int(Bk.ok.sum()))
F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()]].drop_duplicates("i"); F["adj"] = Bk.adj(F.i.to_numpy()); F["bw"] = badwin[F.i.to_numpy()]
E = F.assign(setup=F.codes.str.split()).explode("setup")
rows = []
for s, g in E.groupby("setup"):
    for wn, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(g.d.to_numpy(), w); x = g[m]
        if len(x) < 30: continue
        a, b = x.adj.mean(), x.adj[~x.bw].mean()
        rows.append({"setup": s, "window": wn, "n": len(x), "n_touched": int(x.bw.sum()), "adj_all": round(a, 3), "adj_clean": round(b, 3), "delta": round(b - a, 3)})
R = pd.DataFrame(rows).sort_values("delta"); R.to_csv(f"{H}/impact.csv", index=False)
print("touched fires", int(F.bw.sum()), "of", len(F)); print(R.reindex(R.delta.abs().sort_values(ascending=False).index).head(15).to_string(index=False))
