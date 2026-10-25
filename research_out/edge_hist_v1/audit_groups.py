"""EDGE_HIST_V1 step 1b — per dependent setup, which external source it needs (one source group emptied at a time on the
production 60-month frame; outcome-free)."""
import os, sys, json, time
import numpy as np, pandas as pd
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import edge_replay as er
H = os.path.dirname(os.path.abspath(__file__)); t0 = time.time()
GROUPS = {"RS_sectorETF": ["_load_rs_ref"], "VIX": ["_load_vix_ref"], "OB_days": ["_load_ob_days"],
          "INTRADAY_1H_15m": ["_load_h1", "_load_m15rsi", "_load_qzcap", "_load_m15_zdom", "_load_h1_quiet", "_load_h1_dr", "_load_intraday_lines"]}


def emptied(x):
    if isinstance(x, (pd.Series, pd.DataFrame)): return x.iloc[0:0]
    if isinstance(x, dict): return {}
    if isinstance(x, (set, frozenset)): return type(x)()
    if isinstance(x, tuple): return tuple(emptied(v) for v in x)
    if isinstance(x, list): return []
    return x


REAL = {L: getattr(er, L) for g in GROUPS.values() for L in g}
VAL = {L: f() for L, f in REAL.items()}
raw = er._pull(60, 3_000_000); raw = raw[0] if isinstance(raw, tuple) else raw
A = er._prep(raw.copy()); cols = [c for c in A.columns if c.startswith("E_")]
mA = {c: A[c].fillna(False).astype(bool).to_numpy() for c in cols}; del A
names = dict((col, nm) for nm, col in er.SETUPS); need = {}
for gname, Ls in GROUPS.items():
    for L, f in REAL.items():
        setattr(er, L, (lambda v: (lambda *a, **k: v))(emptied(VAL[L]) if L in Ls else VAL[L]))
    B = er._prep(raw.copy())
    for c in cols:
        a = mA[c]; b = B[c].fillna(False).astype(bool).to_numpy()
        if (a != b).sum() > 0.01 * max(a.sum(), 1) and c in names:
            need.setdefault(names[c], []).append(gname)
    del B; print(f"[{time.time()-t0:.0f}s] {gname} done", flush=True)
import collections
cnt = collections.Counter("+".join(sorted(v)) for v in need.values())
json.dump({"need": need, "combos": cnt}, open(f"{H}/deps_by_source.json", "w"), indent=1)
print(json.dumps(cnt, indent=1))
