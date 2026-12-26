"""hist_build/fill_parity.py [year] — 60 symbols the app DB does hold were sent through the FILL path too; compare every mark with the app's own
matrix (lake X_prod_<year>) on the same (symbol, day) rows. Prints per row: fires in the app, fires in the fill, recall, precision."""
import os, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import numpy as np, pandas as pd
from scipy import sparse
from analytics import n03_marks as N, paths
import json
y = int(sys.argv[1]) if len(sys.argv) > 1 else 2023
REAL = paths.MARKS_DIR; reg = json.load(open(f"{REAL}/registry.json"))
V3 = N._v3(); V3.V2.load = N._load_union(V3.V2); sig, now, _ = V3.registry()
idx = {m: i for i, m in enumerate(reg["marks"])}; idx2 = {m: idx[m] for m in now if m in idx and not m.startswith(("v4:", "T|")) and m.split(":")[0] not in V3.EXTRA}
tmp = tempfile.mkdtemp(prefix="fill_parity_"); paths.MARKS_DIR = tmp; N.FILL["days"] = f"{N.FILL_D}/parity.parquet"
N._year(V3, "fill", y, sig, idx, idx2, len(idx), print)
load = lambda d, e: (sparse.load_npz(f"{d}/X_{e}_{y}.npz").tocsr(), pd.read_parquet(f"{d}/keys_{e}_{y}.parquet"))
XF, KF = load(tmp, "fill"); XP, KP = load(REAL, "prod")
pos = pd.Series(np.arange(len(KP)), index=pd.MultiIndex.from_arrays([KP.ticker, KP.d])).reindex(pd.MultiIndex.from_arrays([KF.ticker, KF.d])); ok = pos.notna().to_numpy()
W = len(idx); wide = lambda X: sparse.csr_matrix((X.data, X.indices, X.indptr), shape=(X.shape[0], W))
A = wide(XP)[pos[ok].astype(int).to_numpy()]; B = wide(XF)[np.flatnonzero(ok)]; A.data[:] = 1; B.data[:] = 1
both = np.asarray(A.multiply(B).sum(0)).ravel(); a = np.asarray(A.sum(0)).ravel(); b = np.asarray(B.sum(0)).ravel()
row = [("T|" + m.split("|")[1]) if m.startswith("T|") else "v4" if m.startswith("v4:") else m.split(":")[0] if ":" in m else "db" for m in reg["marks"]]
D = pd.DataFrame({"m": reg["marks"], "row": row, "app": a, "fill": b, "both": both}); D.to_parquet(f"{N.FILL_D}/parity_marks_{y}.parquet", index=False)
G = D.groupby("row")[["app", "fill", "both"]].sum(); G["recall"] = (G.both / G.app).round(3); G["precision"] = (G.both / G.fill).round(3)
print(f"{y}: rows compared {ok.sum()} of {len(KF)} · recall {both.sum() / a.sum():.4f} · precision {both.sum() / b.sum():.4f}")
print(G.sort_values("app", ascending=False).to_string())
