"""PIVOT_LTF_V2 — POST-HOC DESCRIPTIVE add-on (after the sealed 0/3 result, user question 2026-12-11): do the app's 🔄% / 🔄+ turn
chance and the 💥15m digits (O / M / C / Δ / Δu) separate fake from real swing breaks, beyond the late-push score and the next morning,
and do they carry money? No verdict — every window is already seen. usage: backend/.venv/bin/python research_out/pivot_ltf_v2/turn15_desc.py"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
assert sha(f"{RO}/pivot_ltf_v1/data/events.parquet") == "a5a2a7c3b3beeb77", "inputs changed"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; BAR = 0.19; FT = {"H1_pp": 3.0, "H2_pp": -5.0}
DQ = [0.12, 0.25, 0.43, 0.72]; DPQ = [1.7, 2.31]; BQ = [3, 5]
FEATS = {"vol_last_hour": 1, "vol_first_hour": -1, "last_hour": 1, "first_hour": -1, "t_extreme": 1, "max_beyond": -1}
rng = np.random.default_rng(SPEC["seed"])
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk
o, c = np.asarray(bk.o, float), np.asarray(bk.c, float); E_ = bk.ends_of; idx = np.arange(n)
ended = D[E_ - 1] < "2026-10-01"
valid = bk.ok & (idx + 1 < E_) & ((idx + 20 < E_) | ended)
jj = np.minimum(idx + 20, E_ - 1)
h20 = np.where(valid, (c[jj] / o[np.minimum(idx + 1, n - 1)] - 1) * 100, np.nan)
m_ = bk.ok & np.isfinite(h20); MK = pd.Series(h20[m_]).groupby(D[m_]).mean().reindex(D).to_numpy()
st_ = np.r_[np.nan, np.abs(np.diff(np.log(np.where(c > 0, c, np.nan))))]; st_[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
cb = np.r_[0, np.cumsum(np.nan_to_num(st_, nan=0) > 0.35)]
log("frame ready")

X = pd.read_parquet(f"{RO}/pivot_ltf_v1/data/events.parquet")
X = X[X.nbins.notna()].reset_index(drop=True)
r = X.row.to_numpy(np.int64)
assert (D[r] == X.d.to_numpy()).all() and (tk[r] == X.tk.to_numpy()).all(), "break rows do not align with Book21"
s = np.where(X.up.to_numpy(bool), 1.0, -1.0)
kk = np.full(len(X), 99); Pv = X.P.to_numpy(); upv = X.up.to_numpy(bool)
for i in range(len(X)):
    t = r[i]
    for j in range(1, 6):
        if t + j >= E_[t]: break
        if (c[t + j] <= Pv[i]) if upv[i] else (c[t + j] >= Pv[i]): kk[i] = j; break
X["k"] = kk
X["SM"] = s * (h20[r] - MK[r]); X["RAW"] = s * h20[r]
same1 = (r + 1 < E_[r]); ct1 = np.where(same1, c[np.minimum(r + 1, n - 1)], np.nan)
P1030 = X.NEXT_raw_1030.to_numpy(float) * ct1 / X.NEXT_raw_last.to_numpy(float)
R1030 = np.where(valid[r] & np.isfinite(P1030), (c[jj[r]] / P1030 - 1) * 100, np.nan)
X["S1030"] = s * (R1030 - MK[r]); X["RAW1030"] = s * R1030
X["fake"] = (X.k <= 5).astype(float)
seam = (cb[np.minimum(r + 22, n)] - cb[np.maximum(r - 20, 0)]) > 0
U = (X.nbins >= 20) & (np.abs(np.log(X.basis)) < 0.02) & bk.ok[r] & ~seam & np.isfinite(X.SM)
X = X[U.to_numpy()].reset_index(drop=True); r = X.row.to_numpy(np.int64)
X["cell"] = X.up.astype(int) * 1000 + np.digitize(X.dist, DQ) * 100 + np.digitize(X.depth, DPQ) * 10 + np.digitize(X.back_bars, BQ)
X["end"] = D[jj[r]]
X["band"] = np.where(X.close < 21, "<21", np.where(X.close < 89, "21-89", ">=89"))
log("breaks in the universe", len(X), "| up / down", int(X.up.sum()), int((~X.up).sum()))



sys.path.insert(0, f"{os.path.dirname(RO)}/backend"); sys.path.insert(0, f"{RO}/p89_ladder_v1")
from features import lake_to_book
from analytics.engine import Store
l2b, cov, dup = lake_to_book(bk); stv = Store.get()
def flag(a):
    f = np.zeros(n, bool); rr = l2b[stv.atom_rows(a)]; f[rr[rr >= 0]] = True; return f
for nm in ("pct", "plus"):
    b = np.zeros(n, np.int8)
    for k, a in ((1, f"🔄%:{nm}30-39"), (2, f"🔄%:{nm}40-49"), (3, f"🔄%:{nm}≥50")):
        b[flag(a)] = k
    X[nm] = b[r]
log("🔄 bins on breaks", {nm: X[nm].value_counts().sort_index().to_dict() for nm in ("pct", "plus")})
import pyarrow.parquet as pq, pyarrow.compute as pc
V = pq.read_table(f"{RO}/v15_turn20_v1/data/v15_norms.parquet", columns=["sym", "d", "o", "c", "m", "crel"]).to_pandas()
X = X.merge(V, on=["sym", "d"], how="left"); del V
X["DL"] = X.m - X.c; X["DU"] = X.c - X.o
log("💥15m matched", round(float(X.o.notna().mean()), 4))
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "PROD": ("2022-01-03", "2026-09-30")}
FEATS = {"vol_last_hour": 1, "vol_first_hour": -1, "last_hour": 1, "first_hour": -1, "t_extreme": 1, "max_beyond": -1}


def cq(Z, col, k):
    return Z.groupby("cell")[col].transform(lambda x: pd.qcut(x.rank(method="first"), k, labels=False) if len(x) >= 3 * k else np.nan)


def wd(Z, by, qcol, hi, lo, y="fake"):
    g = Z[Z[qcol].isin([hi, lo])].groupby(by + [qcol])[y].agg(["mean", "size"]).unstack(qcol).dropna()
    if g.empty: return np.nan
    w = np.minimum(g[("size", hi)], g[("size", lo)]); return float(((g[("mean", hi)] - g[("mean", lo)]) * w).sum() / w.sum())


out = {}
for w, (lo, hi) in WIN.items():
    Z = X[(X.d >= lo) & (X.end <= hi)].dropna(subset=list(FEATS)).copy()
    Z["late"] = sum(sg * Z.groupby("cell")[f].transform(lambda x: (x - x.mean()) / (x.std() + 1e-12)) for f, sg in FEATS.items())
    Z["lq"] = cq(Z, "late", 5); Z["nq"] = cq(Z, "NEXT_first_hour", 3)
    Z["adj"] = Z.SM - Z.groupby("cell").SM.transform("mean")
    Z["hi"] = (Z.plus == 3).astype(int); Z["hp"] = (Z.pct == 3).astype(int)
    R = {}
    for dn, upv in (("HH", True), ("LL", False)):
        G = Z[Z.up == upv]; o_ = {"n": int(len(G))}
        o_["fake_by_plus"] = {int(k): [round(float(v) * 100, 1), int(s)] for k, (v, s) in G.groupby("plus").fake.agg(["mean", "size"]).iterrows()}
        o_["fake_by_pct"] = {int(k): [round(float(v) * 100, 1), int(s)] for k, (v, s) in G.groupby("pct").fake.agg(["mean", "size"]).iterrows()}
        o_["plus50_vs_none_pp_in_cell"] = round(wd(G, ["cell"], "plus", 3, 0) * 100, 1)
        o_["plus50_vs_none_pp_in_cell_x_late"] = round(wd(G.dropna(subset=["lq"]), ["cell", "lq"], "plus", 3, 0) * 100, 1)
        o_["plus50_vs_none_pp_in_cell_x_late_x_next"] = round(wd(G.dropna(subset=["lq", "nq"]), ["cell", "lq", "nq"], "plus", 3, 0) * 100, 1)
        o_["late_Q5_vs_Q1_pp_in_cell_x_plus"] = round(wd(G.dropna(subset=["lq"]), ["cell", "plus"], "lq", 4, 0) * 100, 1)
        o_["SM_by_plus"] = {int(k): round(float(v), 3) for k, v in G.groupby("plus").adj.mean().items()}
        o_["SM_plus50_minus_none"] = round(float(G[G.plus == 3].adj.mean() - G[G.plus == 0].adj.mean()), 3)
        yr = {}
        for y in sorted(set(G.d.str[:4])):
            a, b = G[(G.plus == 3) & (G.d.str[:4] == y)], G[(G.plus == 0) & (G.d.str[:4] == y)]
            if len(a) > 20 and len(b) > 20: yr[y] = round(float(a.adj.mean() - b.adj.mean()), 2)
        o_["SM_plus50_minus_none_yearly"] = yr
        Q_ = G.dropna(subset=["o"]).copy(); v15 = {}
        for f in ("o", "m", "c", "crel", "DL", "DU"):
            Q_["q_"] = cq(Q_, f, 5); v15[f] = round(wd(Q_.dropna(subset=["q_"]), ["cell"], "q_", 4, 0) * 100, 1)
        o_["v15_Q5_minus_Q1_fake_pp"] = v15
        o_["spearman"] = {"c~vol_last_hour": round(float(Q_.c.corr(Q_.vol_last_hour, method="spearman")), 2),
                          "o~vol_first_hour": round(float(Q_.o.corr(Q_.vol_first_hour, method="spearman")), 2),
                          "DU~late": round(float(Q_.DU.corr(Q_.late, method="spearman")), 2),
                          "plus~late": round(float(Q_.plus.corr(Q_.late, method="spearman")), 2)}
        R[dn] = o_
        log(w, dn, json.dumps(o_, ensure_ascii=False))
    out[w] = R
json.dump(out, open(f"{H}/turn15_desc.json", "w"), indent=1, ensure_ascii=False)
log("done")
