"""Z2G_L46_ER_V1 features — NO outcomes. Writes data/er.parquet: (sym, d, zl) for every lake bar with EDGE & RS on t."""
import os, sys
import numpy as np, pandas as pd
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N
EDGE = np.zeros(N, bool)
for n_ in [n for n in st.idx if n.startswith("EDGE:")] + ["v4:x_edges_any"]: EDGE[st.atom_rows(n_)] = True
RS = np.asarray(st.dense_arr("C:rs")) == 1; ER = EDGE & RS
B = pd.read_parquet(paths.BARS, columns=["sym", "d"]); assert len(B) == N
f = pd.DataFrame({"sym": B.sym.astype(str).to_numpy()[ER], "d": B.d.astype(str).str[:10].to_numpy()[ER]})
zp = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz", "lsig"])
zp = zp[(zp.tz.astype(str) == "Z2G") & (zp.lsig.astype(str) == "L46")]
zk = set(zip(zp.sym.astype(str), zp.d.astype(str).str[:10]))
f["zl"] = [(s, d) in zk for s, d in zip(f.sym, f.d)]
dup = int(f.duplicated(["sym", "d"]).sum()); print("ER rows", len(f), "dups", dup, "ZL share", round(f.zl.mean(), 4))
f = f.drop_duplicates(["sym", "d"]); f.to_parquet(f"{H}/data/er.parquet", index=False); print("wrote", len(f))
