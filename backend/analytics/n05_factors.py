"""N0.5 + N1.3 — daily factor returns and the factor-free outcome A_idio (docs/analytics_brain_architecture.html).

Why: RS_ROWS_V1 showed that in 2024-26 almost every Superchart row "worked" with RS because RS itself paid (+1.75) — a period
factor, not a property of the rows. Every report must separate the factor part from the signal part.

Per date d and outcome kind k (h20, book60), over every eligible bar (Book21 universe), one cross-sectional OLS
    A_k,i = a + b_rs·rs_i + b_mom·mom_i + b_rev·rev_i + b_dd·dd_i + b_size·size_i + Σ_s g_s·sector_s,i + e_i
  rs   = C:rs (1 intact / 0 broken; unknown → 0 and its own dummy)       mom = P:ret60 quintile − 2      rev = P:ret5 quintile − 2
  dd   = P:dd60 quintile − 2                                            size = z-score over the day of log(close · avg_vol20)
  sector = 11 GICS sectors from data/sector_map.json (+ unknown); exposures are all known at the close of d (no lookahead).
The slopes are the day's FACTOR RETURNS (what every stock with that exposure earned over the horizon) → lake/factors.parquet.
A_idio = e (the residual) → atoms/out/AI_<k>.npy. Like the A cell control, it uses same-date outcomes of OTHER stocks, which is
an attribution, not a forecast: a signal that only rode RS in 2024-26 keeps its A but loses its A_idio."""
import os, sys, json, time
import numpy as np, pandas as pd
from . import paths

A = os.path.join(paths.LAKE, "atoms"); DN = os.path.join(A, "dense"); OUT = os.path.join(A, "out")
KINDS = ("h20", "book60")
FACT = ("rs", "mom", "rev", "dd", "size")


def build(log=print):
    t0 = time.time()
    from .engine import Store
    st = Store.get()
    elig = np.asarray(st.elig); rows = np.flatnonzero(elig)
    day = np.asarray(st.day)[rows]
    o = np.argsort(day, kind="stable"); rows, day = rows[o], day[o]
    rs = np.asarray(np.load(os.path.join(DN, "C:rs.npy"), mmap_mode="r")[rows]).astype(float)
    rs_unk = (rs < 0).astype(float); rs[rs < 0] = 0
    def q(name):
        x = np.asarray(np.load(os.path.join(DN, f"P:{name}.npy"), mmap_mode="r")[rows]).astype(float); x[x < 0] = 2; return x - 2
    mom, rev, dd = q("ret60"), q("ret5"), q("dd60")
    B = pd.read_parquet(paths.BARS, columns=["sym", "close", "avg_vol_20d"])
    dv = np.log(np.clip(B.close.to_numpy(float)[rows] * B.avg_vol_20d.to_numpy(float)[rows], 1, None))
    smap = json.load(open(os.path.join(paths.ROOT, "data", "sector_map.json")))
    sec = B.sym.to_numpy()[rows]; del B
    sec = pd.Series(sec).str.split("~").str[0].map(lambda s: smap.get(s, "") or "?").to_numpy()
    sec_codes, sec_idx = np.unique(sec, return_inverse=True)
    log("N0.5 rows", len(rows), "sectors", len(sec_codes), f"[{time.time()-t0:.0f}s]")
    bounds = np.r_[0, np.flatnonzero(np.diff(day)) + 1, len(day)]
    Y = {k: np.asarray(st.Akind[k][rows], np.float64) for k in KINDS}
    AI = {k: np.full(st.N, np.nan, np.float32) for k in KINDS}
    fac = {k: [] for k in KINDS}
    S = np.eye(len(sec_codes))[sec_idx]                                                   # sector dummies (n × S)
    for b0, b1 in zip(bounds[:-1], bounds[1:]):
        sl = slice(b0, b1); n = b1 - b0
        size = dv[sl]; size = (size - size.mean()) / (size.std() + 1e-9)
        X = np.column_stack([rs[sl], mom[sl], rev[sl], dd[sl], size, rs_unk[sl], S[sl][:, 1:], np.ones(n)])
        for k in KINDS:
            y = Y[k][sl]; ok = np.isfinite(y)
            if ok.sum() < 50:
                continue
            beta, *_ = np.linalg.lstsq(X[ok], y[ok], rcond=None)
            res = np.full(n, np.nan); res[ok] = y[ok] - X[ok] @ beta
            AI[k][rows[sl]] = res.astype(np.float32)
            fac[k].append((int(day[b0]), int(ok.sum()), *[float(x) for x in beta[:5]]))
    for k in KINDS:
        np.save(os.path.join(OUT, f"AI_{k}.npy"), AI[k])
    F = []
    for k in KINDS:
        f = pd.DataFrame(fac[k], columns=["day", "n", *FACT]); f["kind"] = k; f["d"] = st.days[f.day.to_numpy()]; F.append(f)
    F = pd.concat(F, ignore_index=True); F.to_parquet(os.path.join(paths.LAKE, "factors.parquet"), index=False)
    log("N0.5 factors", {k: {c: round(float(F[F.kind == k][c].mean()), 3) for c in FACT} for k in KINDS}, f"[{time.time()-t0:.0f}s]")


if __name__ == "__main__":
    build(); sys.exit(0)
