"""EDGE_HIST_V1 step 1 — which Edge setups depend on inputs the 2003-2021 history does not have (1H/15m loaders,
sector-ETF RS, VIX, order-block days)? Empirical: on the PRODUCTION frame (60 months), build every E_* mask twice —
normal, and with all external loaders returning empty — and compare. Outcome-free (masks only)."""
import os, sys, json, time
import numpy as np, pandas as pd
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import edge_replay as er
H = os.path.dirname(os.path.abspath(__file__)); t0 = time.time()
LOADERS = ["_load_h1", "_load_m15rsi", "_load_qzcap", "_load_m15_zdom", "_load_h1_quiet", "_load_h1_dr",
           "_load_intraday_lines", "_load_vix_ref", "_load_rs_ref", "_load_ob_days"]


def emptied(x):
    if isinstance(x, (pd.Series, pd.DataFrame)): return x.iloc[0:0]
    if isinstance(x, dict): return {}
    if isinstance(x, frozenset): return frozenset()
    if isinstance(x, set): return set()
    if isinstance(x, tuple): return tuple(emptied(v) for v in x)
    if isinstance(x, list): return []
    return x


raw = er._pull(60, 3_000_000)
raw = raw[0] if isinstance(raw, tuple) else raw
A = er._prep(raw.copy()); cols = [c for c in A.columns if c.startswith("E_")]
mA = {c: A[c].fillna(False).astype(bool).to_numpy() for c in cols}; keyA = (A.ticker + "|" + A.date.astype(str)).to_numpy()
del A; print(f"[{time.time()-t0:.0f}s] normal frame, {len(cols)} masks", flush=True)
emp = {}
for L in LOADERS:
    real = getattr(er, L)()
    emp[L] = emptied(real)
    setattr(er, L, (lambda v: (lambda *a, **k: v))(emp[L]))
B = er._prep(raw.copy()); keyB = (B.ticker + "|" + B.date.astype(str)).to_numpy()
assert (keyA == keyB).all()
out = {}
for c in cols:
    a = mA[c]; b = B[c].fillna(False).astype(bool).to_numpy() if c in B else np.zeros(len(a), bool)
    na, nb = int(a.sum()), int(b.sum()); diff = int((a != b).sum())
    out[c] = {"n_normal": na, "n_no_external": nb, "changed": diff, "share_changed": round(diff / max(na, 1), 4)}
dep = {c: v for c, v in out.items() if v["share_changed"] > 0.01}
names = dict((col, nm) for nm, col in er.SETUPS)
res = {"setups_total": len(er.SETUPS), "masks": len(cols),
       "independent": sorted(names.get(c, c) for c in out if c not in dep and c in names),
       "dependent": {names.get(c, c): v for c, v in dep.items() if c in names}, "all": out}
json.dump(res, open(f"{H}/deps.json", "w"), indent=1)
print(f"[{time.time()-t0:.0f}s] independent {len(res['independent'])} / dependent {len(res['dependent'])}")
for k, v in res["dependent"].items(): print("  DEP", k, v)
