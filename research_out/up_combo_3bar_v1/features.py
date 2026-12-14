"""UP_COMBO_3BAR_V1 — features only (no outcome, no bar after t). The user 2026-12-14: "modi exla sambariani vnaxot" — the UP_COMBO search for THREE-BAR combinations.
Same rows and signals as research_out/up_combo_mine_v1. Every signal exists three times: "@t" (decision bar), "@p" (t-1), "@p2" (t-2), same chain (rows have >= 60 bars of history).
EVENT filter (computed without any outcome): UP_COMBO_2BAR_V1 picked slow states (RS held 61+ days, far from pivots, TR phase) that are true on every bar, so its "two-bar" combinations were
one picture. Here an atom is minable only if it is EVENT-like: among the MINE-date rows where it is on at t, it was also on at t-1 in < 50 % of them (persistence < 0.5).
Each version is kept when it is on >= 2,000 and <= 60 % of the MINE-date rows.
→ data/idx_{t,p,p2}.npy + ip_{t,p,p2}.npy (positions in up_combo_mine_v1/data/rows.parquet), data/atoms_{t,p,p2}.json, data/persistence.json, data/meta.json
usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/up_combo_3bar_v1/features.py"""
import os, sys, json, time, gc
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO); P1 = f"{RO}/up_combo_mine_v1"
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
from analytics import paths  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
LA = f"{paths.LAKE}/atoms"; MINE_HI = "2012-12-31"; DENSE = ("P:ret5", "P:ret20", "P:ret60", "P:dd60", "P:pos20", "P:volr", "P:atrchg", "P:e20", "P:e50", "P:e200", "P:rsi", "C:rs", "C:spy")
R = pd.read_parquet(f"{P1}/data/rows.parquet", columns=["sym", "d"]); nR = len(R)
L = pd.read_parquet(paths.BARS, columns=["ticker", "sym", "d"]); NL = len(L); tid = pd.factorize(L.ticker)[0]; L["lr"] = np.arange(NL, dtype=np.int64)
L = L[L.sym.isin(set(R.sym.unique())) & (L.d >= "2003-12-01")]; assert not L.duplicated(["sym", "d"]).any()
lr = R.merge(L[["sym", "d", "lr"]], on=["sym", "d"], how="left").lr.to_numpy(); del L; gc.collect()
assert np.isfinite(lr).all(); lr = lr.astype(np.int64); assert (tid[lr - 2] == tid[lr]).all(), "t-2 is on another chain"
mine = (R.d.to_numpy() <= MINE_HI); n_mine = int(mine.sum())
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; pos_of = {x: i for i, x in enumerate(names)}; indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64)
rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r"); base = json.load(open(f"{P1}/data/atoms.json"))


def positions(nm, lag):
    if "=" in nm and nm.split("=")[0] in DENSE:
        dn, v = nm.split("="); a = np.asarray(np.load(f"{LA}/dense/{dn}.npy", mmap_mode="r"))[lr - lag]; return np.flatnonzero(a == int(v)).astype(np.int32)
    m = np.full(NL, -1, np.int32); m[lr - lag] = np.arange(nR, dtype=np.int32)
    j = pos_of[nm]; e = m[np.asarray(rows_all[indptr[j]:indptr[j] + nrows[j]])]; return np.sort(e[e >= 0]).astype(np.int32)


keep = {0: [], 1: [], 2: []}; parts = {0: [], 1: [], 2: []}; pers = {}
for q, nm in enumerate(base):
    e0 = positions(nm, 0); e1 = positions(nm, 1)
    m0 = e0[mine[e0]]; pr = float(len(np.intersect1d(m0, e1[mine[e1]], assume_unique=True)) / max(len(m0), 1)); pers[nm] = round(pr, 3)
    if pr >= 0.5: continue
    for lag, e in ((0, e0), (1, e1), (2, positions(nm, 2))):
        k = int(mine[e].sum())
        if 2000 <= k <= 0.6 * n_mine: keep[lag].append(nm); parts[lag].append(e)
    if q % 300 == 0: log("atoms", q, "event-like kept @t", len(keep[0]))
for lag, tag in ((0, "t"), (1, "p"), (2, "p2")):
    np.save(f"{H}/data/ip_{tag}.npy", np.r_[0, np.cumsum([len(p) for p in parts[lag]])].astype(np.int64)); np.save(f"{H}/data/idx_{tag}.npy", np.concatenate(parts[lag]))
    json.dump(keep[lag], open(f"{H}/data/atoms_{tag}.json", "w"), ensure_ascii=False)
json.dump(pers, open(f"{H}/data/persistence.json", "w"), ensure_ascii=False)
ev = [x for x, v in pers.items() if v < 0.5]
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "rows": int(nR), "atoms_considered": len(base), "event_like": len(ev), "persistent_dropped": len(base) - len(ev),
     "kept": {k: len(v) for k, v in zip(("t", "p", "p2"), (keep[0], keep[1], keep[2]))}, "examples_event": ev[:15],
     "examples_dropped": [x for x, v in sorted(pers.items(), key=lambda z: -z[1])][:10]}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1, ensure_ascii=False); print(json.dumps(M, ensure_ascii=False)); log("done")
