# Diagnostic only (no outcomes): is the 1W study-vs-store gap explained by the store's 2021-06 history start?
import sys, os, json, numpy as np, pandas as pd
H = __import__("os").path.dirname(__import__("os").path.abspath(__file__))
sys.path.insert(0, H); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/research_out/protocol_v2")
import features as F
bk, L5 = F._book(); B = bk.B
F.G.update(h=bk.h, l=bk.l, c=bk.c, atr=B.atr_14.to_numpy(float),
           dn=pd.to_datetime(pd.Series(bk.D)).to_numpy().astype("datetime64[D]").astype(np.int64))
lo, hi = "2024-01-01", F.LAST
st = pd.read_parquet("/Users/sachoki/Desktop/sachoki-desktop/data/struct_chain.parquet")
st = st[(st.tf == "1w") & (st.ev == "exit") & (st.dir == "up") & (st.n >= 3) & (st.date >= lo) & (st.date <= hi)]
dn = lambda d: pd.to_datetime(pd.Series(d)).to_numpy().astype("datetime64[D]").astype(np.int64)
key_s = set(zip(st.ticker, (dn(st.date) - 2) // 7))
syms = set(st.ticker)
sym = B.sym.astype(str).to_numpy()
starts = bk.starts; ends = np.r_[starts[1:], bk.n]
res = {}
for label, cut in (("full_history", None), ("from_2021-06", "2021-06-01")):
    ks = set(); nall = 0
    for s, e in zip(starts, ends):
        s, e = int(s), int(e)
        if not (set(sym[s:e][-300:]) & syms):
            continue
        if cut:
            k = np.searchsorted(bk.D[s:e], cut); s = s + int(k)
            if e - s < 60: continue
        for x in F._one_1w((s, e)):
            r = x[0]
            if x[1] >= 3 and lo <= bk.D[r] <= hi:
                ks.add((sym[r], (int(F.G["dn"][r]) - 2) // 7))
    ks = {k for k in ks if k[0] in syms}
    both = ks & key_s
    res[label] = {"study_events": len(ks), "store_events": len(key_s), "both": len(both),
                  "store_found_in_study": round(len(both) / max(len(key_s), 1), 3),
                  "study_found_in_store": round(len(both) / max(len(ks), 1), 3)}
    print(label, res[label], flush=True)
json.dump(res, open(f"{H}/data/validate_1w_diag.json", "w"), indent=1)
