"""RESID_DELTA_V1 features — NO outcomes. Input data/l500_daily.parquet (build.py --l500: daily 1m-polarity delta + causal
residual z per (sym, src) series). Output data/rows.parquet: one row per liquid-500 EVAL row (up_combo_mine_v1 rows: row, sym, d)
with a residual value, plus arms.
  cr20   = sum of resid_z over the last 20 sessions of the series / sqrt(20)        (known at the close of t)
  first  = 10 previous stored sessions of the series all known and none beyond the threshold (review fix 1)
  H1 arm a1 = cr20 ≥ +2 & first           ctl c1 = cr20 finite & cr20 < +2
  H2 arm a2 = nearhi & cr20 ≤ −2 & first   ctl c2 = nearhi & cr20 finite & cr20 > −2
  nearhi = c ≥ 0.95 × max(h, last 60 sessions incl. t) on the series' own 1m-built daily bars
Descriptive comparators (same rules): raw = cum20 of the 1m delta share standardised on the previous 250 sessions;
cand = the same built from our candle-shape delta. r60 = c / c 60 sessions earlier − 1 (series)."""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
A = pd.read_parquet(f"{H}/data/l500_daily.parquet", columns=["sym", "src", "d", "h", "c", "dpct", "cand_dpct", "resid_z"])
A = A.sort_values(["sym", "src", "d"]).reset_index(drop=True)
g = A.groupby(["sym", "src"], sort=False)
S20 = np.sqrt(20)
A["cr20"] = g.resid_z.transform(lambda x: x.rolling(20, min_periods=20).sum()) / S20
def zcum(col):
    mu = g[col].transform(lambda x: x.shift(1).rolling(250, min_periods=150).mean())
    sd = g[col].transform(lambda x: x.shift(1).rolling(250, min_periods=150).std())
    A["_z"] = (A[col] - mu) / sd
    return A.groupby(["sym", "src"], sort=False)["_z"].transform(lambda x: x.rolling(20, min_periods=20).sum()) / S20
A["raw20"] = zcum("dpct"); A["cand20"] = zcum("cand_dpct")
A["hi60"] = g.h.transform(lambda x: x.rolling(60, min_periods=60).max())
A["nearhi"] = (A.c >= 0.95 * A.hi60) & A.hi60.notna()
A["r60"] = g.c.transform(lambda x: x / x.shift(60) - 1)
for k in ("cr20", "raw20", "cand20"):
    A[f"{k}_pmax10"] = A.groupby(["sym", "src"], sort=False)[k].transform(lambda x: x.shift(1).rolling(10, min_periods=10).max())
    A[f"{k}_pmin10"] = A.groupby(["sym", "src"], sort=False)[k].transform(lambda x: x.shift(1).rolling(10, min_periods=10).min())
log("series features", len(A))
E = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row", "sym", "d"]); E["d"] = pd.to_datetime(E.d)
E = E.merge(A.drop(columns=["_z"]), on=["sym", "d"], how="inner")
bk = Book21(first="2004-01-02", last="2026-12-31")
assert (bk.D.astype(str)[E.row.to_numpy()] == E.d.dt.strftime("%Y-%m-%d").to_numpy()).all(), "row/date misaligned"
assert (np.asarray(bk.B["sym"]).astype(str)[E.row.to_numpy()] == E.sym.to_numpy()).all(), "row/sym misaligned"
E = E[np.isfinite(E.cr20)].reset_index(drop=True)
def arms(k):
    v = E[k]; a1 = (v >= 2) & (E[f"{k}_pmax10"] < 2); c1 = v < 2
    a2 = E.nearhi & (v <= -2) & (E[f"{k}_pmin10"] > -2); c2 = E.nearhi & (v > -2)
    return a1, c1, a2, c2
E["a1"], E["c1"], E["a2"], E["c2"] = arms("cr20")
for k, p in (("raw20", "raw"), ("cand20", "cand")):
    ok = np.isfinite(E[k]); a1, c1, a2, c2 = arms(k)
    E[f"{p}_a1"], E[f"{p}_c1"], E[f"{p}_a2"], E[f"{p}_c2"] = a1 & ok, c1 & ok, a2 & ok, c2 & ok
E["d"] = E.d.dt.strftime("%Y-%m-%d")
keep = ["row", "sym", "src", "d", "cr20", "raw20", "cand20", "nearhi", "r60", "a1", "c1", "a2", "c2",
        "raw_a1", "raw_c1", "raw_a2", "raw_c2", "cand_a1", "cand_c1", "cand_a2", "cand_c2"]
E = E[keep]; E.to_parquet(f"{H}/data/rows.parquet", index=False)
y = E.d.str[:4]
meta = {"rows": len(E), "dup_row": int(E.row.duplicated().sum()), "syms": int(E.sym.nunique()), "d_min": E.d.min(), "d_max": E.d.max(),
        "n_a1": int(E.a1.sum()), "n_c1": int(E.c1.sum()), "n_a2": int(E.a2.sum()), "n_c2": int(E.c2.sum()),
        "a1_by_year": E[E.a1].groupby(y).size().to_dict(), "a2_by_year": E[E.a2].groupby(y).size().to_dict(),
        "n_raw_a1": int(E.raw_a1.sum()), "n_cand_a1": int(E.cand_a1.sum()), "n_raw_a2": int(E.raw_a2.sum()), "n_cand_a2": int(E.cand_a2.sum()),
        "overlap_a1_raw_a1": round(float((E.a1 & E.raw_a1).sum() / max(E.a1.sum(), 1)), 3),
        "overlap_a1_cand_a1": round(float((E.a1 & E.cand_a1).sum() / max(E.a1.sum(), 1)), 3)}
json.dump(meta, open(f"{H}/data/meta.json", "w"), indent=1); log(json.dumps(meta))
