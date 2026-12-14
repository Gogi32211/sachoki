"""UP_COMBO_2BAR_V1 — features only (no outcome, no bar after t). The user 2026-12-14: "kargi exla orbariani kombinacia" — the UP_COMBO_MINE_V1 search with TWO-BAR combinations.
Same rows (2,788,545 liquid-500 EVAL rows), same signals and filters as research_out/up_combo_mine_v1; every signal now exists twice: "@t" (on the decision bar) and "@p" (on the
previous bar of the same chain, lake row - 1; every row has >= 60 bars of history). An atom version is kept when it is on >= 5,000 and <= 60 % of the MINE-date rows.
→ data/idx_t.npy + data/ip_t.npy, data/idx_p.npy + data/ip_p.npy (positions in rows.parquet of up_combo_mine_v1), data/atoms_t.json, data/atoms_p.json, data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/up_combo_2bar_v1/features.py"""
import os, sys, json, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO); P1 = f"{RO}/up_combo_mine_v1"
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
from analytics import paths  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
LA = f"{paths.LAKE}/atoms"; MINE_HI = "2012-12-31"
R = pd.read_parquet(f"{P1}/data/rows.parquet", columns=["sym", "d"]); nR = len(R)
L = pd.read_parquet(paths.BARS, columns=["ticker", "sym", "d"]); NL = len(L); tid = pd.factorize(L.ticker)[0]; L["lr"] = np.arange(NL, dtype=np.int64)
L = L[L.sym.isin(set(R.sym.unique())) & (L.d >= "2003-12-01")]; assert not L.duplicated(["sym", "d"]).any(), "duplicate (sym, d) in the lake"
lr = R.merge(L[["sym", "d", "lr"]], on=["sym", "d"], how="left").lr.to_numpy(); del L; gc.collect()
assert np.isfinite(lr).all(); lr = lr.astype(np.int64); assert (tid[lr - 1] == tid[lr]).all(), "a previous bar is on another chain"
l2p = np.full(NL, -1, np.int32); l2p[lr - 1] = np.arange(nR, dtype=np.int32)        # lake row of the PREVIOUS bar → position of the decision row
mine = (R.d.to_numpy() <= MINE_HI); n_mine = int(mine.sum())
Z = np.load(f"{P1}/data/inc.npz"); np.save(f"{H}/data/idx_t.npy", Z["idx"]); np.save(f"{H}/data/ip_t.npy", Z["indptr"]); del Z; gc.collect()
names_t = json.load(open(f"{P1}/data/atoms.json")); json.dump(names_t, open(f"{H}/data/atoms_t.json", "w"), ensure_ascii=False); log("@t store copied", len(names_t))
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; pos_of = {x: i for i, x in enumerate(names)}; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r"); keep, parts = [], []
for q, nm in enumerate(names_t):
    if "=" in nm and nm.split("=")[0] in ("P:ret5", "P:ret20", "P:ret60", "P:dd60", "P:pos20", "P:volr", "P:atrchg", "P:e20", "P:e50", "P:e200", "P:rsi", "C:rs", "C:spy"):
        dn, v = nm.split("="); a = np.asarray(np.load(f"{LA}/dense/{dn}.npy", mmap_mode="r"))[lr - 1]; e = np.flatnonzero(a == int(v)).astype(np.int32)
    else:
        j = pos_of[nm]; e = l2p[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])]; e = np.sort(e[e >= 0])
    k = int(mine[e].sum())
    if 5000 <= k <= 0.6 * n_mine: keep.append(nm); parts.append(e.astype(np.int32))
    if q % 400 == 0: log("atoms", q, "kept @p", len(keep))
np.save(f"{H}/data/ip_p.npy", np.r_[0, np.cumsum([len(p) for p in parts])].astype(np.int64)); np.save(f"{H}/data/idx_p.npy", np.concatenate(parts))
json.dump(keep, open(f"{H}/data/atoms_p.json", "w"), ensure_ascii=False)
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "rows": int(nR), "atoms_t": len(names_t), "atoms_p": len(keep), "nnz_p": int(sum(len(p) for p in parts))}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(M)); log("done")
