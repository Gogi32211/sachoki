"""CROWD_RESID_V1 — features only (no outcome). Plan approved 2026-12-15 ("ki, daluqe da gaushvi").
Events = research_out/crowd_13f_v1/data/events.parquet (sealed inputs of CROWD_13F_V1, unchanged). Momentum state on bar t (all known at t's close):
  r60  = close(t)/close(t-60) − 1 within the Book21 chain (needs 60 prior bars)
  rs21 = lake atom T|🏆 RS დღე|🏆21-60 or 🏆61+ on t (sector-RS intact >= 21 days); rs_known = C:rs >= 0
  e200u = EMA200(t) > EMA200(t-20), needs >= 220 bars in the chain
→ data/mom.parquet (row, sym, d, r60, rs21, rs_known, e200u, e200_known)"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from analytics import paths  # noqa: E402
E = pd.read_parquet(f"{RO}/crowd_13f_v1/data/events.parquet", columns=["row", "sym", "d"])
bk = Book21(first="2004-01-02", last="2026-12-31"); tk = np.asarray(bk.tk).astype(str); c = pd.Series(bk.c)
g = c.groupby(tk, sort=False); k = g.cumcount().to_numpy()
r60 = (c / g.shift(60) - 1).to_numpy()
e200 = g.transform(lambda s: s.ewm(span=200, adjust=False).mean()); e200u = (e200 > e200.groupby(tk, sort=False).shift(20)).to_numpy() & (k >= 220)
row = E.row.to_numpy()
# lake atoms: map (sym, d) → lake row
LA = f"{paths.LAKE}/atoms"
L = pd.read_parquet(paths.BARS, columns=["sym", "d"]); NL = len(L); L["lr"] = np.arange(NL, dtype=np.int64)
L = L[L.sym.isin(set(E.sym)) & (L.d >= "2013-01-01")].drop_duplicates(["sym", "d"], keep="last")
lr = E.merge(L, on=["sym", "d"], how="left").lr.to_numpy()
hit = np.isfinite(lr); lri = np.where(hit, lr, 0).astype(np.int64)
l2e = np.full(NL, -1, np.int64); l2e[lri[hit]] = np.flatnonzero(hit)
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r"); rs21 = np.zeros(len(E), bool)
for x in ("T|🏆 RS დღე|🏆21-60", "T|🏆 RS დღე|🏆61+"):
    j = names.index(x); e = l2e[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])]; rs21[e[e >= 0]] = True
crs = np.asarray(np.load(f"{LA}/dense/C:rs.npy", mmap_mode="r"))
rs_known = hit & (np.where(hit, crs[lri], -1) >= 0)
O = pd.DataFrame({"row": row, "sym": E.sym, "d": E.d, "r60": r60[row], "rs21": rs21, "rs_known": rs_known, "e200u": e200u[row], "e200_known": (k >= 220)[row]})
O.to_parquet(f"{H}/data/mom.parquet", index=False)
M = {"events": len(O), "lake_match": round(float(hit.mean()), 4), "rs_known": round(float(rs_known.mean()), 4), "rs21_share": round(float(rs21[rs_known].mean()), 4),
     "r60_known": round(float(np.isfinite(O.r60).mean()), 4), "e200u_share": round(float(O.e200u.mean()), 4), "dup": int(O.duplicated(["sym", "d"]).sum()), "e200_unknown_share": round(float(1 - O.e200_known.mean()), 4), "abs_r60_gt3 (basis seams)": int((O.r60.abs() > 3).sum())}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1); print(M)
