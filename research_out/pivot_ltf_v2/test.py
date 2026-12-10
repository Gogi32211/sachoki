"""PIVOT_LTF_V2 — sealed test (code adapted from FAKE_BREAK_LTF_V2/test.py). usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/pivot_ltf_v2/test.py <seal16> > research_out/pivot_ltf_v2/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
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


def in_win(w):
    lo, hi = WIN[w]; return (X.d >= lo).to_numpy() & (X.end <= hi).to_numpy()


def cell_q(Z, col, k):
    return Z.groupby("cell")[col].transform(lambda x: pd.qcut(x.rank(method="first"), k, labels=False) if len(x) >= 3 * k else np.nan)


def wdiff(Z, qcol, hi, lo, ycol="fake"):
    g = Z[Z[qcol].isin([hi, lo])].groupby(["cell", qcol])[ycol].agg(["mean", "size"]).unstack(qcol).dropna()
    if g.empty: return np.nan
    w = np.minimum(g[("size", hi)], g[("size", lo)])
    return float(((g[("mean", hi)] - g[("mean", lo)]) * w).sum() / w.sum())


def boot2(a_val, a_day, b_val, b_day, block=True, B=5000):
    """lower 2.5 % bound of mean(a) − mean(b); days resampled together (stationary, mean block 20)."""
    days = np.unique(np.r_[a_day, b_day]); nd = len(days)
    ia, ib = np.searchsorted(days, a_day), np.searchsorted(days, b_day)
    Sa, Na = np.bincount(ia, a_val, nd), np.bincount(ia, None, nd); Sb, Nb = np.bincount(ib, b_val, nd), np.bincount(ib, None, nd)
    out = np.empty(B)
    for k in range(B):
        if block:
            st0 = rng.integers(nd, size=nd); new = rng.random(nd) < 1 / 20; new[0] = True
            grp = np.cumsum(new) - 1; first = np.flatnonzero(new); ii = (st0[first][grp] + (np.arange(nd) - first[grp])) % nd
        else:
            ii = rng.integers(nd, size=nd)
        w = np.bincount(ii, minlength=nd)
        out[k] = (w @ Sa) / max(w @ Na, 1) - (w @ Sb) / max(w @ Nb, 1)
    return float(np.percentile(out, 100 * ALPHA))


def h1(Z, bounds):
    Z = Z.dropna(subset=list(FEATS)).copy()
    z = sum(sg * Z.groupby("cell")[f].transform(lambda x: (x - x.mean()) / (x.std() + 1e-12)) for f, sg in FEATS.items())
    Z["late"] = z; Z["q"] = cell_q(Z, "late", 5); Z = Z[Z.q.notna()]
    Z["adj"] = Z.SM - Z.groupby("cell").SM.transform("mean"); Z["adjraw"] = Z.RAW - Z.groupby("cell").RAW.transform("mean")
    a, b = Z[Z.q == 0], Z[Z.q == 4]
    out = {"n": int(len(Z)), "days": int(Z.d.nunique()),
           "fake_by_q": {int(k): round(float(v) * 100, 1) for k, v in Z.groupby("q").fake.mean().items()},
           "fake_Q5_minus_Q1_pp": round(wdiff(Z, "q", 4, 0) * 100, 2),
           "delta": round(float(a.adj.mean() - b.adj.mean()), 3), "delta_raw": round(float(a.adjraw.mean() - b.adjraw.mean()), 3),
           "SM_by_q": {int(k): round(float(v), 3) for k, v in Z.groupby("q").adj.mean().items()}}
    yrs = {}
    for y in sorted(set(Z.d.str[:4])):
        A_, B_ = a[a.d.str[:4] == y], b[b.d.str[:4] == y]
        if len(A_) and len(B_): yrs[y] = round(float(A_.adj.mean() - B_.adj.mean()), 3)
    out["yearly"] = yrs; out["years_pos"] = f"{sum(v > 0 for v in yrs.values())}/{len(yrs)}"
    if bounds:
        out["block_bound"] = round(boot2(a.adj.to_numpy(), a.d.to_numpy(), b.adj.to_numpy(), b.d.to_numpy(), True), 3)
        out["day_bound"] = round(boot2(a.adj.to_numpy(), a.d.to_numpy(), b.adj.to_numpy(), b.d.to_numpy(), False), 3)
    out["by_dir"] = {}
    for dn, up in (("up", True), ("down", False)):
        Zd = Z[Z.up == up]; ad, bd = Zd[Zd.q == 0], Zd[Zd.q == 4]
        out["by_dir"][dn] = {"fake_by_q": {int(k): round(float(v) * 100, 1) for k, v in Zd.groupby("q").fake.mean().items()},
                             "delta": round(float(ad.adj.mean() - bd.adj.mean()), 3), "n": int(len(Zd))}
    out["by_band"] = {bn: round(float(Z[(Z.q == 0) & (Z.band == bn)].adj.mean() - Z[(Z.q == 4) & (Z.band == bn)].adj.mean()), 3) for bn in ("<21", "21-89", ">=89")}
    return out


def h2(Z, bounds):
    Z = Z[np.isfinite(Z.NEXT_first_hour) & (Z.NEXT_nbins >= 4) & np.isfinite(Z.S1030)].copy()
    Z["t"] = cell_q(Z, "NEXT_first_hour", 3); Z = Z[Z.t.notna()]
    Z["adj"] = Z.S1030 - Z.groupby("cell").S1030.transform("mean"); Z["adjraw"] = Z.RAW1030 - Z.groupby("cell").RAW1030.transform("mean")
    top = Z[Z.t == 2]
    out = {"n": int(len(Z)), "days": int(Z.d.nunique()),
           "fake_by_tercile": {int(k): round(float(v) * 100, 1) for k, v in Z.groupby("t").fake.mean().items()},
           "fake_top_minus_bottom_pp": round(wdiff(Z, "t", 2, 0) * 100, 2),
           "fake_top_minus_bottom_pp_without_k1": round(wdiff(Z[Z.k != 1], "t", 2, 0) * 100, 2),
           "delta": round(float(top.adj.mean()), 3), "delta_raw": round(float(top.adjraw.mean()), 3),
           "adj_by_tercile": {int(k): round(float(v), 3) for k, v in Z.groupby("t").adj.mean().items()}}
    yrs = {y: round(float(g.adj.mean()), 3) for y, g in top.groupby(top.d.str[:4])}
    out["yearly"] = yrs; out["years_pos"] = f"{sum(v > 0 for v in yrs.values())}/{len(yrs)}"
    if bounds:
        out["block_bound"] = round(block_bound(top.adj.to_numpy(), top.d.to_numpy(), ALPHA), 3)
        out["day_bound"] = round(day_bound(top.adj.to_numpy(), top.d.to_numpy(), ALPHA), 3)
    out["by_dir"] = {dn: {"fake_by_tercile": {int(k): round(float(v) * 100, 1) for k, v in Z[Z.up == up].groupby("t").fake.mean().items()},
                          "delta": round(float(Z[(Z.up == up) & (Z.t == 2)].adj.mean()), 3)} for dn, up in (("up", True), ("down", False))}
    out["by_band"] = {bn: round(float(top[top.band == bn].adj.mean()), 3) for bn in ("<21", "21-89", ">=89")}
    return out


def h3(Z, bounds):
    Z = Z[~Z.up].dropna(subset=list(FEATS)).copy()
    z = sum(sg * Z.groupby("cell")[f].transform(lambda x: (x - x.mean()) / (x.std() + 1e-12)) for f, sg in FEATS.items())
    Z["late"] = z; Z["q"] = cell_q(Z, "late", 5); Z = Z[Z.q.notna()]
    Z["L"] = -Z.SM; Z["adj"] = Z.L - Z.groupby("cell").L.transform("mean")
    a, b = Z[Z.q == 4], Z[Z.q < 4]
    out = {"n": int(len(Z)), "days": int(Z.d.nunique()), "delta": round(float(a.adj.mean() - b.adj.mean()), 3),
           "long_by_q": {int(k): round(float(v), 3) for k, v in Z.groupby("q").adj.mean().items()}, "raw_long_Q5": round(float(-a.RAW.mean()), 3)}
    yrs = {}
    for y in sorted(set(Z.d.str[:4])):
        A_, B_ = a[a.d.str[:4] == y], b[b.d.str[:4] == y]
        if len(A_) and len(B_): yrs[y] = round(float(A_.adj.mean() - B_.adj.mean()), 3)
    out["yearly"] = yrs; out["years_pos"] = f"{sum(v > 0 for v in yrs.values())}/{len(yrs)}"
    if bounds:
        out["block_bound"] = round(boot2(a.adj.to_numpy(), a.d.to_numpy(), b.adj.to_numpy(), b.d.to_numpy(), True), 3)
        out["day_bound"] = round(boot2(a.adj.to_numpy(), a.d.to_numpy(), b.adj.to_numpy(), b.d.to_numpy(), False), 3)
    out["by_band"] = {bn: round(float(a[a.band == bn].adj.mean() - b[b.band == bn].adj.mean()), 3) for bn in ("<21", "21-89", ">=89")}
    return out


res = {"seal": SEAL, "windows": {}}
for w in WIN:
    Z = X[in_win(w)]
    res["windows"][w] = {"H1": h1(Z, w == "VERIFY"), "H2": h2(Z, w == "VERIFY"), "H3": h3(Z, w == "VERIFY")}
    log(w, "H3", res["windows"][w]["H3"])
    for hh in ("H1", "H2"):
        v = res["windows"][w][hh]
        log(w, hh, {k: v.get(k) for k in ("n", "days", "fake_by_q", "fake_by_tercile", "fake_Q5_minus_Q1_pp", "fake_top_minus_bottom_pp",
                                         "fake_top_minus_bottom_pp_without_k1", "delta", "delta_raw", "block_bound", "day_bound", "years_pos") if k in v})
        log("   by_dir", v["by_dir"], "| by_band", v["by_band"])
V = res["windows"]["VERIFY"]; VER = {}
for hh, key, ok_ft in (("H1", "fake_Q5_minus_Q1_pp", lambda x: x >= FT["H1_pp"]), ("H2", "fake_top_minus_bottom_pp", lambda x: x <= FT["H2_pp"]), ("H3", None, None)):
    v = V[hh]; yp, yn = (int(z) for z in v["years_pos"].split("/"))
    if key is not None and not ok_ft(v[key]): VER[hh] = "STOP (first test)"
    elif v["delta"] >= BAR and v["block_bound"] > 0 and yp >= 6 and v["days"] >= 200: VER[hh] = "SUPPORTED"
    elif v["delta"] >= BAR / 2 and v["day_bound"] > 0: VER[hh] = "WEAK"
    else: VER[hh] = "NULL"
res["verdicts"] = VER; log("VERDICTS", VER)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
