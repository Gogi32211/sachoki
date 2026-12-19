"""TZZT_LGBM_V1 — features only (reads NO outcome: no R2 / A2, no forward bar). usage (repo root):
    taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/tzzt_lgbm_v1/features.py > research_out/tzzt_lgbm_v1/features.out 2>&1
Events = every liquid-500 TZZT bar t (T(t−3) Z(t−2) Z(t−1) T(t), contiguous rows of one chain, chain age ≥ 120) from
research_out/tzzt_reclaim_v1/tzzt_frame.py (Book21 2004-01-02 .. 2026-12-18). Features known at the close of t:
  CODE  the four TZ code ids (t−3 … t), reclaim = close(t) > close(t−3), band, ATR quintile
  SIG   every analytics-lake atom with 20-year coverage (FURIE excluded) as two binary columns: on t (@t) and in t−3 … t−1 (@w);
        kept if its MINE (≤ 2012-12-31) frequency is 0.5 … 99.5 %.
Output data/events.parquet (row, d, sym), data/code_X.npy, data/sig_X.npz, data/sig_cols.json, data/features_meta.json."""
import os, sys, json, time, hashlib, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path[:0] = [f"{RO}/tzzt_reclaim_v1", f"{ROOT}/backend"]
import numpy as np, pandas as pd, scipy.sparse as sp, pyarrow.parquet as pq
from tzzt_frame import build
from analytics import paths
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"; MINE_HI = "2012-12-31"
X = build(); bk, n, D, tk, TZ = X["bk"], X["n"], X["D"], X["tk"], X["TZ"]
ev = np.flatnonzero(X["M"]["arm"] | X["M"]["noreclaim"]); nA = len(ev)
log("TZZT liquid-500 events", nA)
codes = sorted(set(TZ[TZ != ""])); cid = {c: i for i, c in enumerate(codes)}
aq = np.full(n, -1, np.int64); el = np.flatnonzero(bk.ok); aq[el] = bk.aq(el)
CX = np.stack([np.array([cid[c] for c in TZ[ev - k]], np.int16) for k in (3, 2, 1, 0)] +
              [X["M"]["arm"][ev].astype(np.int16), bk.band[ev].astype(np.int16), aq[ev].astype(np.int16)], axis=1)
np.save(f"{H}/data/code_X.npy", CX)
# frame row → lake row (same mapping as reversal_anatomy_v1)
LT = pq.read_table(paths.BARS, columns=["ticker", "d"]).to_pandas()
ltk = LT.ticker.astype("category"); code = ltk.cat.codes.to_numpy(); cats = ltk.cat.categories
st_ = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; en_ = np.r_[st_[1:], len(code)]
rngmap = {cats[code[a]]: (int(a), int(b_)) for a, b_ in zip(st_, en_)}; ld = LT.d.astype(str).to_numpy(); NL = len(LT); del LT, ltk, code
b2l = np.full(n, -1, np.int64)
for s, e in zip(bk.starts, np.r_[bk.starts[1:], n]):
    t = tk[s]
    if t not in rngmap: continue
    a, b_ = rngmap[t]; p_ = a + np.searchsorted(ld[a:b_], D[s:e])
    okp = p_ < b_; okp[okp] = ld[p_[okp]] == D[s:e][okp]; b2l[s:e] = np.where(okp, p_, -1)
del ld; gc.collect()
lag = np.stack([np.where(b2l[ev - k] >= 0, b2l[ev - k], NL) for k in range(4)])
match = {f"t-{k}": round(100 * float((b2l[ev - k] >= 0).mean()), 2) for k in range(4)}
yrs = pd.Series(b2l[ev] >= 0).groupby(D[ev].astype("U4")).mean().round(3).to_dict()
log("lake match %", match, "by year", yrs)
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r"); cov = meta["coverage"]
use = [x for x in names if cov.get(x, {}).get("hist") and "〰 FURIE" not in x]
mine = D[ev] <= MINE_HI; n_mine = int(mine.sum())
cols, ri, ci = [], [], []; bm = np.zeros(NL + 1, bool)
for q, nm in enumerate(use):
    k_ = names.index(nm); rr = np.asarray(rows_all[indptr[k_]:indptr[k_] + nrows[k_]]); bm[rr] = True
    on_t = bm[lag[0]]; win = bm[lag[1]] | bm[lag[2]] | bm[lag[3]]; bm[rr] = False
    for tag, f in (("t", on_t), ("w", win)):
        s_ = float(f[mine].mean())
        if 0.005 <= s_ <= 0.995:
            neg = float(f.mean()) > 0.5
            r_ = np.flatnonzero(~f if neg else f); ri.append(r_.astype(np.int32)); ci.append(np.full(len(r_), len(cols), np.int32)); cols.append(("NOT " if neg else "") + f"{nm}@{tag}")
    if q % 400 == 0: log("atoms", q, "/", len(use), "kept", len(cols))
SX = sp.csr_matrix((np.ones(sum(map(len, ri)), np.float32), (np.concatenate(ri), np.concatenate(ci))), shape=(nA, len(cols)))
sp.save_npz(f"{H}/data/sig_X.npz", SX); json.dump(cols, open(f"{H}/data/sig_cols.json", "w"), ensure_ascii=False)
pd.DataFrame({"row": ev.astype(np.int64), "d": D[ev], "sym": bk.B.sym.astype(str).to_numpy()[ev] if "sym" in bk.B else tk[ev]}).to_parquet(f"{H}/data/events.parquet", index=False)
M = {"events": nA, "mine_events": n_mine, "codes": codes, "code_cols": ["c_t3", "c_t2", "c_t1", "c_t0", "reclaim", "band", "atr_q"],
     "sig_atoms_considered": len(use), "sig_columns": len(cols), "nnz": int(SX.nnz), "lake_match_%": match, "lake_match_by_year": yrs,
     "lake_atoms_built": meta.get("built"),
     "sha16": {k: sha(f"{H}/data/{k}") for k in ("events.parquet", "code_X.npy", "sig_X.npz", "sig_cols.json")}}
json.dump(M, open(f"{H}/data/features_meta.json", "w"), indent=1, ensure_ascii=False); log({k: v for k, v in M.items() if k not in ("codes", "lake_match_by_year")})
