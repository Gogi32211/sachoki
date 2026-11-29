"""ROW_TIERS_DESC — exit-rule comparison on the L5 row (user 2026-11-29: "modi exla abc gavaketot da shevadarot").
Raw own-ticker outcomes only (no market / SPY). Entry open[t+1] + 15 bp, exit − 15 bp.
  A5/A10/A20  close[t+k] / entry − 1 (no stop)
  B           hard stop −8 % (open gap → open, else the stop price), time exit at the close of bar t+20
  C           target +10 % / stop −7 %, first touched wins (both in one bar → stop, conservative; open gaps → open), time exit close t+20
Per token and period (2004-12 / 2013-21 / 2022-26): raw mean, median, win %, and OWN-TICKER excess = outcome − the same
ticker's mean outcome over all its eligible bars in that period. Which rule to keep: the one whose token ordering is most stable
(Spearman of own-excess 2004-12 vs 2013-21, and 2004-21 vs 2022-26) and widest (spread). Descriptive."""
import json, os, sys, time
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/research_out/protocol_v2")
import numpy as np, pandas as pd
from numba import njit
import logging; logging.disable(logging.WARNING)
from analytics import paths
from analytics.engine import Store
from book2 import Book21
H = os.path.dirname(os.path.abspath(__file__)); S = 0.0015
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
st = Store.get()
D_last = pd.read_parquet(paths.BARS, columns=["d"]).d.astype(str).max()
bk = Book21(first="2004-01-02", last=D_last, hist=paths.BARS)
assert bk.n == st.N, (bk.n, st.N)
o, h, l, c = (np.asarray(x, np.float64) for x in (bk.o, bk.h, bk.l, bk.c)); ends = np.asarray(bk.ends_of, np.int64)
el = np.flatnonzero(np.asarray(st.elig)); log("frame", bk.n, "eligible", len(el))

@njit(cache=False)
def sim(o, h, l, c, idx, ends, S, stop, target, hold):
    out = np.full(len(idx), np.nan)
    for k in range(len(idx)):
        b = idx[k]; jend = ends[b]
        if b + hold >= jend: continue
        e = o[b + 1] * (1 + S)
        if not (e > 0): continue
        sp = e * (1 - stop); tp = e * (1 + target) if target > 0 else 1e300; r = np.nan
        for q in range(b + 1, b + hold + 1):
            if q > b + 1 and o[q] <= sp: r = o[q] / e - 1 - S; break
            if q > b + 1 and o[q] >= tp: r = o[q] / e - 1 - S; break
            if l[q] <= sp: r = sp / e - 1 - S; break
            if h[q] >= tp: r = tp / e - 1 - S; break
        if r != r: r = c[b + hold] / e - 1 - S
        out[k] = r * 100
    return out

OUT = {}
for k in (5, 10, 20):
    ex = el + k; ok = ex < ends[el]; r = np.full(len(el), np.nan)
    r[ok] = (c[ex[ok]] / (o[el[ok] + 1] * (1 + S)) - 1 - S) * 100; OUT[f"A{k}"] = r
OUT["B"] = sim(o, h, l, c, el, ends, S, 0.08, 0.0, 20); log("B done")
OUT["C"] = sim(o, h, l, c, el, ends, S, 0.07, 0.10, 20); log("C done")
yr = st.year[np.asarray(st.day)[el]]; tk = np.asarray(st.tid)[el]
per = np.where(yr <= 2012, 0, np.where(yr <= 2021, 1, 2)); PN = ("04-12", "13-21", "22-26")
pos = np.full(st.N, -1, np.int64); pos[el] = np.arange(len(el))
EXC = {}
for s, r in OUT.items():
    key = tk.astype(np.int64) * 3 + per
    g = pd.Series(r).groupby(key).transform("mean").to_numpy(); EXC[s] = r - g
def stats(ix):
    res = {}
    for s in OUT:
        r, x = OUT[s][ix], EXC[s][ix]; p = per[ix]; d = {}
        for j, pn in enumerate(PN):
            m = (p == j) & np.isfinite(r)
            if m.sum() < 100: d[pn] = None; continue
            d[pn] = {"n": int(m.sum()), "mean": round(float(r[m].mean()), 3), "med": round(float(np.median(r[m])), 3),
                     "win": round(float((r[m] > 0).mean() * 100), 1), "own": round(float(x[m].mean()), 3)}
        m = (p <= 1) & np.isfinite(r)
        d["04-21_own"] = round(float(x[m].mean()), 3) if m.sum() >= 100 else None
        res[s] = d
    return res
res = {"ALL": stats(np.arange(len(el)))}
for nm in sorted(n for n in st.idx if n.startswith("bar_line5:")):
    r = st.atom_rows(nm); ix = pos[r]; ix = ix[ix >= 0]; res[nm] = stats(ix); log(nm, len(ix))
json.dump(res, open(f"{H}/abc_l5.json", "w"), indent=1)
from scipy.stats import spearmanr
summ = {}
for s in OUT:
    rows = [(v[s]["04-12"]["own"], v[s]["13-21"]["own"], v[s]["04-21_own"], v[s]["22-26"]["own"]) for k, v in res.items()
            if k != "ALL" and all(v[s].get(p) for p in PN)]
    a = np.array(rows); r12 = spearmanr(a[:, 0], a[:, 1]).correlation; r3 = spearmanr(a[:, 2], a[:, 3]).correlation
    summ[s] = {"tokens": len(a), "rho_0412_vs_1321": round(float(r12), 2), "rho_0421_vs_2226": round(float(r3), 2),
               "spread_0421": round(float(a[:, 2].max() - a[:, 2].min()), 2),
               "ALL": {p: res["ALL"][s][p] for p in PN}}
    log(s, summ[s])
json.dump(summ, open(f"{H}/abc_summary.json", "w"), indent=1); log("end")
