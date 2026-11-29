"""ROW_TIERS_DESC — L5 sequences (1/2/3/4 bars) under every exit rule (user 2026-11-29: "2 barianis garda 3 bariani da 4 bariani …
shedegebi ABC samive sistemit"). Exits as abc.py: A5 / A10 / A20 (no stop), B (−8 % stop, 20 bars), C (+10 % / −7 %, 20 bars).
Outcome = own-ticker excess (outcome − the same ticker's mean in that period). EVERY bar of a sequence must be lake-eligible (the
'·' liquidity-entry artefact is gone). Rule per sequence: ±1 = ≥ 0.25 in both 2004-12 and 2013-21, ±2 = ≥ 0.5, n ≥ 200 per period.
'adds' = beats its LAST token alone by ≥ 0.25 the same way in both periods. 2022-26 = the check."""
import json, os, sys, time
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/research_out/protocol_v2")
import numpy as np, pandas as pd
from numba import njit
import logging; logging.disable(logging.WARNING)
from analytics import paths
from analytics.engine import Store
from book2 import Book21
H = os.path.dirname(os.path.abspath(__file__)); S = 0.0015; PREF = "bar_line5:"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
st = Store.get()
D_last = pd.read_parquet(paths.BARS, columns=["d"]).d.astype(str).max()
bk = Book21(first="2004-01-02", last=D_last, hist=paths.BARS); assert bk.n == st.N
o, h, l, c = (np.asarray(x, np.float64) for x in (bk.o, bk.h, bk.l, bk.c)); ends = np.asarray(bk.ends_of, np.int64)
E = np.asarray(st.elig); el = np.flatnonzero(E); tid = np.asarray(st.tid)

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
OUT["B"] = sim(o, h, l, c, el, ends, S, 0.08, 0.0, 20); OUT["C"] = sim(o, h, l, c, el, ends, S, 0.07, 0.10, 20)
yr = st.year[np.asarray(st.day)[el]]; per = np.where(yr <= 2012, 0, np.where(yr <= 2021, 1, 2))
gkey = tid[el].astype(np.int64) * 3 + per
X = {s: r - pd.Series(r).groupby(gkey).transform("mean").to_numpy() for s, r in OUT.items()}
names = sorted(n for n in st.idx if n.startswith(PREF)); NT = len(names); NONE = NT
tok = np.full(st.N, NONE, np.int64)
for j, n in enumerate(names): tok[st.atom_rows(n)] = j
lab = [n.split(":", 1)[1] for n in names] + ["·"]
KEYS = {}
for L in (1, 2, 3, 4):
    key = np.zeros(len(el), np.int64); valid = np.ones(len(el), bool)
    for s_ in range(L):
        r = el - s_; v = r >= 0; v[v] &= (tid[r[v]] == tid[el[v]]) & E[r[v]] & (tok[r[v]] != NONE); valid &= v
        key = key * (NT + 1) + np.where(v, tok[np.clip(r, 0, None)], 0)
    KEYS[L] = np.where(valid, key, -1)
def dec(k, L):
    seq = []
    for _ in range(L): seq.append(lab[k % (NT + 1)]); k //= NT + 1
    return seq                                                     # oldest … bar t
res = {"summary": {}, "rows": {}}
for s in OUT:
    x = X[s]; fin = np.isfinite(x)
    T1 = pd.DataFrame({"k": KEYS[1], "p": per, "x": x})[fin & (KEYS[1] >= 0)].groupby(["k", "p"]).x.mean().unstack("p")
    for L in (1, 2, 3, 4):
        df = pd.DataFrame({"k": KEYS[L], "p": per, "x": x})[fin & (KEYS[L] >= 0)]
        g = df.groupby(["k", "p"]).x.agg(["mean", "size"]).unstack("p"); rows = []
        for k, row in g.iterrows():
            m, n = row["mean"], row["size"]
            if any(not (n.get(p, 0) >= 200) for p in (0, 1, 2)): continue
            a, b, hh = m[0], m[1], m[2]
            t = 2 if a >= .5 and b >= .5 else 1 if a >= .25 and b >= .25 else -2 if a <= -.5 and b <= -.5 else -1 if a <= -.25 and b <= -.25 else 0
            seq = dec(int(k), L); li = names.index(PREF + seq[-1])
            la, lb, lh = (T1.loc[li, p] for p in (0, 1, 2))
            adds = bool(L > 1 and t != 0 and ((t > 0 and a - la >= .25 and b - lb >= .25) or (t < 0 and a - la <= -.25 and b - lb <= -.25)))
            rows.append({"seq": " → ".join(seq), "n": [int(n[0]), int(n[1]), int(n[2])], "own": [round(a, 2), round(b, 2), round(hh, 2)],
                         "last": [round(la, 2), round(lb, 2), round(lh, 2)], "tier": t, "adds": adds,
                         "keep": None if t == 0 else bool(np.sign(hh) == np.sign(t)),
                         "adds_keep": None if not adds else bool(np.sign(hh - lh) == np.sign(t))})
        rk = [r_ for r_ in rows if r_["tier"]]; ad = [r_ for r_ in rk if r_["adds"]]
        res["summary"][f"{s}|{L}"] = {"seqs": len(rows), "ranked": len(rk), "keep": round(100 * np.mean([r_["keep"] for r_ in rk]), 1) if rk else None,
                                     "adds": len(ad), "adds_keep": round(100 * np.mean([r_["adds_keep"] for r_ in ad]), 1) if ad else None}
        res["rows"][f"{s}|{L}"] = sorted(rows, key=lambda r_: -abs(r_["own"][0] + r_["own"][1]))
        log(s, L, res["summary"][f"{s}|{L}"])
json.dump(res, open(f"{H}/seq_abc_l5.json", "w"), indent=1, ensure_ascii=False); log("end")
