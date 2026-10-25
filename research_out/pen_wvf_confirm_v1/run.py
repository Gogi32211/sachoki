"""PEN_WVF_CONFIRM_V1 — do the CHIP_CENSUS_V2 VERIFY hints (PEN/WVF inside Edge, PEN/WVF in $8-21) hold on MINE? See spec.json.
usage: backend/.venv/bin/python research_out/pen_wvf_confirm_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from common import Book, edge_fires, window, MINE, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

NB, K = 5000, 4; LO = 100 * 0.05 / K
Bk = Book(seed=20261027); n = Bk.n; tk = Bk.tk; D = Bk.D; rng = np.random.default_rng(20261027)
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
X = a.execute(f"""SELECT ticker, pb_macro_penalty, pb_wvf_confirm FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
assert len(X) == n and (X.ticker.to_numpy() == tk).all()
same_prev = np.r_[False, tk[1:] == tk[:-1]]
ONS = {}
for nm, col in (("PEN", "pb_macro_penalty"), ("WVF", "pb_wvf_confirm")):
    on = X[col].fillna(False).astype(bool).to_numpy()
    ONS[nm] = on & ~(np.r_[False, on[:-1]] & same_prev)
el = np.flatnonzero(Bk.ok); A = np.full(n, np.nan); A[el] = Bk.adj(el)
inM = window(D, MINE)

F = edge_fires(); F["i"] = Bk.index_of(F.ticker, F.d); F = F[F.i.notna()].copy(); F["i"] = F.i.astype(np.int64)
F = F[Bk.ok[F.i.to_numpy()] & inM[F.i.to_numpy()]].drop_duplicates("i").reset_index(drop=True)
F["adj"] = A[F.i.to_numpy()]; F = F[np.isfinite(F.adj)]
E = F.assign(setup=F.codes.str.split()).explode("setup").reset_index(drop=True)
log("MINE edge fires", len(F), "exploded", len(E))


def within_setup(x, d, s, g, nb=NB):
    """stratified diff + day-clustered bootstrap (whole statistic per draw)."""
    keep = pd.DataFrame({"s": s, "g": g}).groupby("s").g.agg(["sum", "size"])
    keep = keep[(keep["sum"] >= 10) & (keep["size"] - keep["sum"] >= 10)].index
    m = np.isin(s, keep); x, d, s, g = x[m], d[m], s[m], g[m]
    days, di = np.unique(d, return_inverse=True); ss, si = np.unique(s, return_inverse=True)
    cell = si * 2 + g.astype(int); nc = len(ss) * 2

    def stat(w):  # w: per-row weight
        sx = np.bincount(cell, w * x, nc); sw = np.bincount(cell, w, nc)
        mu = np.divide(sx, sw, out=np.full(nc, np.nan), where=sw > 0).reshape(-1, 2)
        wt = sw.reshape(-1, 2)[:, 1]; ok = np.isfinite(mu).all(1) & (wt > 0)
        return float((wt[ok] * (mu[ok, 1] - mu[ok, 0])).sum() / wt[ok].sum())
    est = stat(np.ones(len(x)))
    bb = np.empty(nb)
    for b in range(nb):
        c = np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days)).astype(float)
        bb[b] = stat(c[di])
    return est, float(np.percentile(bb, LO)), int(g.sum()), len(ss)


def mean_boot(x, d, nb=NB):
    days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix)
    I = rng.integers(0, len(days), (nb, len(days))); bb = s[I].sum(1) / w[I].sum(1)
    return float(x.mean()), float(np.percentile(bb, LO)), int(len(x))


R = {"seal": SEAL, "window": MINE, "tests": {}}
for nm in ("PEN", "WVF"):
    g = ONS[nm][E.i.to_numpy()]
    est, lo, nch, nset = within_setup(E.adj.to_numpy(), E.d.to_numpy(), E.setup.to_numpy(), g)
    y4 = E.d.astype(str).str[:4].to_numpy()
    yrs = {y: round(within_setup(E.adj.to_numpy()[y4 == y], E.d.to_numpy()[y4 == y], E.setup.to_numpy()[y4 == y], g[y4 == y], nb=1)[0], 3)
           for y in ("2022", "2023")}
    ok = est >= 0.5 and lo > 0 and all(v > 0 for v in yrs.values())
    R["tests"][f"{nm}_in_edge"] = {"est": round(est, 3), "lb": round(lo, 3), "n_chip_rows": nch, "n_setups": nset, "years": yrs,
                                   "pooled_raw_diff": round(float(F.adj[ONS[nm][F.i.to_numpy()]].mean() - F.adj[~ONS[nm][F.i.to_numpy()]].mean()), 3),
                                   "verdict": "CONFIRMED" if ok else "NOT_CONFIRMED"}
    ev = np.flatnonzero(ONS[nm] & Bk.ok & inM & (Bk.band == 0)); ev = ev[np.isfinite(A[ev])]
    est, lo, nn = mean_boot(A[ev], D[ev]); y4 = D[ev].astype("U4")
    yrs = {y: round(float(A[ev][y4 == y].mean()), 3) for y in ("2022", "2023")}
    ok = est >= 0.5 and lo > 0 and all(v > 0 for v in yrs.values())
    R["tests"][f"{nm}_8_21"] = {"est": round(est, 3), "lb": round(lo, 3), "n": nn, "years": yrs, "verdict": "CONFIRMED" if ok else "NOT_CONFIRMED"}
for k, v in R["tests"].items():
    log(k, v)
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
