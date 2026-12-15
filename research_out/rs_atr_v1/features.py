"""RS_ATR_V1 — features only (no outcome). Plan approved 2026-12-15 ("ki, daluqe da gaushvi").
Rows = liquid-500 EVAL rows of research_out/up_combo_mine_v1 MINUS every Edge fire of research_out/edge_booster_v1 (those were seen by ATR in the
UNIVERSAL_BOOSTER_V1 post-hoc look). Per row, lake atoms on bar t: rs21 = T|🏆 RS დღე|🏆21-60 or 🏆61+ ; ctrl = C:rs known AND NOT rs21 (RS fresh 1-20 d or broken).
Rows with C:rs unknown (-1) are dropped.  → data/rows.parquet (row, sym, d, rs21)
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/rs_atr_v1/features.py"""
import os, sys, json, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
from analytics import paths  # noqa: E402
LA = f"{paths.LAKE}/atoms"
R = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row", "sym", "d"]); nR = len(R)
F = pd.read_parquet(f"{RO}/edge_booster_v1/data/fires.parquet", columns=["pos"]); fire = np.zeros(nR, bool); fire[F.pos.to_numpy()] = True
L = pd.read_parquet(paths.BARS, columns=["sym", "d"]); NL = len(L); L["lr"] = np.arange(NL, dtype=np.int64)
L = L[L.sym.isin(set(R.sym.unique())) & (L.d >= "2003-12-01")].drop_duplicates(["sym", "d"], keep="last")
lr = R.merge(L, on=["sym", "d"], how="left").lr.to_numpy(); del L; gc.collect()
assert np.isfinite(lr).all(); lr = lr.astype(np.int64); assert len(np.unique(lr)) == nR
l2e = np.full(NL, -1, np.int32); l2e[lr] = np.arange(nR, dtype=np.int32)
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r"); rs21 = np.zeros(nR, bool)
for x in ("T|🏆 RS დღე|🏆21-60", "T|🏆 RS დღე|🏆61+"):
    j = names.index(x); e = l2e[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])]; rs21[e[e >= 0]] = True
crs = np.asarray(np.load(f"{LA}/dense/C:rs.npy", mmap_mode="r"))[lr]
keep = ~fire & (crs >= 0)
O = pd.DataFrame({"row": R.row.to_numpy()[keep], "sym": R.sym.to_numpy()[keep], "d": R.d.to_numpy()[keep], "rs21": rs21[keep]})
O.to_parquet(f"{H}/data/rows.parquet", index=False)
M = {"liquid_rows": int(nR), "fires_removed": int(fire.sum()), "rs_unknown_removed": int((~fire & (crs < 0)).sum()), "rows": len(O), "rs21_share": round(float(O.rs21.mean()), 4),
     "rs21_on_rs_broken_rows (should be 0)": int((rs21 & (crs == 0)).sum())}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1); print(M)
