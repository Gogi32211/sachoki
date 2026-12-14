"""UP_COMBO_MINE_V1 — features only (no outcome, no bar after t). Plan approved by the user 2026-12-14 ("ki, daiwye"): find a combination of signals ON ONE BAR after which
the probability of a rise is higher than of a fall — above the base rate and out of sample.
Rows = the EVAL rows of research_out/code_level_cluster_v1 (liquid-500 Book21 ok rows, >= 60 bars of history, no close step > 35 % into t-19 … t; 2,788,545 rows 2004-26) with their cell
columns pbk (pos20 bucket) and rbk (10-bar range / ATR bucket).
Signals = every lake atom on bar t that has 20-year coverage (FURIE rows excluded: 5,866 phase atoms of one fitted quantity), the TZ rows added today included, plus the dense
context columns as one atom per value: P:ret5 ret20 ret60 dd60 pos20 volr atrchg e20 e50 e200 rsi (quintiles 0-4), C:rs (0/1), C:spy (0-3). C:band / C:atrq are cell terms, not signals.
An atom is kept when it is on >= 5,000 and <= 60 % of the MINE-date rows (d <= 2012-12-31).
→ data/rows.parquet (row, sym, d, pbk, rbk), data/inc.npz (indptr, idx: for each kept atom the sorted positions of its rows in rows.parquet), data/atoms.json, data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/up_combo_mine_v1/features.py"""
import os, sys, json, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
from analytics import paths  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
LA = f"{paths.LAKE}/atoms"; MINE_HI = "2012-12-31"
R = pd.read_parquet(f"{RO}/code_level_cluster_v1/data/rows.parquet", columns=["row", "sym", "d", "pbk", "rbk"]); nR = len(R)
L = pd.read_parquet(paths.BARS, columns=["sym", "d"]); NL = len(L); L["lr"] = np.arange(NL, dtype=np.int64)
L = L[L.sym.isin(set(R.sym.unique())) & (L.d >= "2003-12-01")].drop_duplicates(["sym", "d"], keep="last")
lr = R.merge(L, on=["sym", "d"], how="left").lr.to_numpy(); del L; gc.collect()
assert np.isfinite(lr).all(), int((~np.isfinite(lr)).sum()); lr = lr.astype(np.int64)
assert len(np.unique(lr)) == nR, "two rows share a lake bar"
l2e = np.full(NL, -1, np.int32); l2e[lr] = np.arange(nR, dtype=np.int32)
mine = (R.d.to_numpy() <= MINE_HI); n_mine = int(mine.sum()); log("rows", nR, "| MINE-date rows", n_mine)
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r"); cov = meta["coverage"]
keep_names, parts = [], []; n_seen = 0


def offer(nm, pos):
    """pos = sorted positions (int32) of the atom's rows in rows.parquet"""
    k = int(mine[pos].sum())
    if 5000 <= k <= 0.6 * n_mine:
        keep_names.append(nm); parts.append(pos.astype(np.int32))


for j, nm in enumerate(names):
    if not cov.get(nm, {}).get("hist") or "〰 FURIE" in nm: continue
    n_seen += 1
    e = l2e[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])]; e = e[e >= 0]
    if len(e): offer(nm, np.sort(e))
    if n_seen % 500 == 0: log("atoms seen", n_seen, "kept", len(keep_names))
for dn in ("P:ret5", "P:ret20", "P:ret60", "P:dd60", "P:pos20", "P:volr", "P:atrchg", "P:e20", "P:e50", "P:e200", "P:rsi", "C:rs", "C:spy"):
    a = np.asarray(np.load(f"{LA}/dense/{dn}.npy", mmap_mode="r"))[lr]
    for v in np.unique(a[a >= 0]): offer(f"{dn}={int(v)}", np.flatnonzero(a == v))
ip = np.r_[0, np.cumsum([len(p) for p in parts])].astype(np.int64)
np.savez(f"{H}/data/inc.npz", indptr=ip, idx=np.concatenate(parts)); json.dump(keep_names, open(f"{H}/data/atoms.json", "w"), ensure_ascii=False)
R.to_parquet(f"{H}/data/rows.parquet", index=False)
fam = pd.Series([("T|" + x.split("|")[1]) if x.startswith("T|") else x.split(":")[0].split("=")[0] for x in keep_names]).value_counts()
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "rows": int(nR), "mine_date_rows": n_mine, "lake_atoms_considered": int(n_seen), "atoms_kept": len(keep_names), "nnz": int(ip[-1]),
     "tz_row_atoms_kept": int(sum(x.startswith("T|TZ ") for x in keep_names)), "dense_atoms_kept": int(sum(x.startswith(("P:", "C:")) and "=" in x for x in keep_names)), "families_top": fam.head(25).to_dict()}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1, ensure_ascii=False); print(json.dumps(M, indent=1, ensure_ascii=False)); log("done")
