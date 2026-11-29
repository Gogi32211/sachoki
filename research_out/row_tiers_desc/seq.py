"""ROW_TIERS_DESC — 2/3/4-bar sequences inside ONE row (user 2026-11-29: "seqvensebi 2-3-4 bariani, rom gadasvlebi vnaxot").
Row = L5 (bar_line5). Each bar's token (or '·' = no L5 token). Sequence = tokens on the k consecutive bars ending at t (same chain).
Outcome = A20 (close[t+20] / open[t+1] − 1, 15 bp each side) minus the SAME ticker's mean A20 in that period (own-ticker excess).
Rule (same as the single tokens): ±1 = own-excess ≥ 0.25 (≤ −0.25) in BOTH 2004-12 and 2013-21, ±2 = ≥ 0.5 in both; n ≥ 200 per period.
'adds' = the sequence beats its LAST token alone by ≥ 0.25 in the same direction in both periods (else it only restates the last bar).
2022-26 = the check: share of ranked sequences keeping their sign (a coin would give ~50 %)."""
import json, os, sys, time
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/research_out/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from analytics import paths
from analytics.engine import Store
from book2 import Book21
H = os.path.dirname(os.path.abspath(__file__)); S = 0.0015; PREF = "bar_line5:"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
st = Store.get()
D_last = pd.read_parquet(paths.BARS, columns=["d"]).d.astype(str).max()
bk = Book21(first="2004-01-02", last=D_last, hist=paths.BARS); assert bk.n == st.N
o, c = np.asarray(bk.o, float), np.asarray(bk.c, float); ends = np.asarray(bk.ends_of, np.int64)
el = np.flatnonzero(np.asarray(st.elig)); tid = np.asarray(st.tid)
names = sorted(n for n in st.idx if n.startswith(PREF)); NT = len(names); NONE = NT
tok = np.full(st.N, NONE, np.int64)
for j, n in enumerate(names): tok[st.atom_rows(n)] = j
lab = [n.split(":", 1)[1] for n in names] + ["·"]
ex = el + 20; ok = ex < ends[el]; R = np.full(len(el), np.nan)
R[ok] = (c[ex[ok]] / (o[el[ok] + 1] * (1 + S)) - 1 - S) * 100
yr = st.year[np.asarray(st.day)[el]]; per = np.where(yr <= 2012, 0, np.where(yr <= 2021, 1, 2))
X = R - pd.Series(R).groupby(tid[el].astype(np.int64) * 3 + per).transform("mean").to_numpy()
fin = np.isfinite(X)
def table(key):
    df = pd.DataFrame({"k": key, "p": per, "x": X})[fin & (key >= 0)]
    g = df.groupby(["k", "p"]).x.agg(["mean", "size"]).unstack("p")
    return g
last = table(tok[el])                                            # single-token baseline (last bar)
res = {}
for L in (2, 3, 4):
    key = np.zeros(len(el), np.int64); valid = np.ones(len(el), bool)
    for s in range(L):
        r = el - s; v = r >= 0; v[v] &= tid[r[v]] == tid[el[v]]; valid &= v
        key = key * (NT + 1) + np.where(v, tok[np.clip(r, 0, None)], 0)
    key = np.where(valid, key, -1)
    g = table(key); out = []
    for k, row in g.iterrows():
        m, n = row["mean"], row["size"]
        if any(not (n.get(p, 0) >= 200) for p in (0, 1, 2)): continue
        a, b, h = m[0], m[1], m[2]
        t = 2 if a >= .5 and b >= .5 else 1 if a >= .25 and b >= .25 else -2 if a <= -.5 and b <= -.5 else -1 if a <= -.25 and b <= -.25 else 0
        seq = []; kk = k
        for s in range(L): seq.append(lab[kk % (NT + 1)]); kk //= NT + 1
        # key was built bar t first (most significant) → decoding with % yields the OLDEST bar first: seq = [t−L+1, …, t]
        li = names.index(PREF + seq[-1]) if seq[-1] != "·" else NONE   # seq[-1] = bar t (last bar)
        la, lb, lh = (last.loc[li, ("mean", p)] if li in last.index else np.nan for p in (0, 1, 2))
        adds = bool(t != 0 and ((t > 0 and a - la >= .25 and b - lb >= .25) or (t < 0 and a - la <= -.25 and b - lb <= -.25)))
        out.append({"seq": " → ".join(seq), "n": [int(n[0]), int(n[1]), int(n[2])], "own": [round(a, 2), round(b, 2), round(h, 2)],
                    "last_tok": [round(la, 2), round(lb, 2), round(lh, 2)], "tier": t, "adds": adds,
                    "check": None if t == 0 else bool(np.sign(h) == np.sign(t)), "check_vs_last": None if not adds else bool(np.sign(h - lh) == np.sign(t))})
    ranked = [x for x in out if x["tier"] != 0]; ad = [x for x in ranked if x["adds"]]
    summ = {"sequences_n200": len(out), "ranked": len(ranked), "ranked_keep_sign_2226": round(np.mean([x["check"] for x in ranked]) * 100, 1) if ranked else None,
            "adds_over_last": len(ad), "adds_keep_2226": round(np.mean([x["check_vs_last"] for x in ad]) * 100, 1) if ad else None}
    res[L] = {"summary": summ, "rows": sorted(out, key=lambda x: -abs(x["own"][0] + x["own"][1]))}
    log(L, summ)
json.dump(res, open(f"{H}/seq_l5.json", "w"), indent=1, ensure_ascii=False); log("end")
