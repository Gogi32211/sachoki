"""descriptive, MINE 2004-12 only: prior-motivated conditions on first retests, alone and together (input to the step-4 plan)."""
import os, sys, json
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, os.path.join(RO, "protocol_v2")); sys.path.insert(0, os.path.join(ROOT, "backend"))
src = open(os.path.join(H, "atlas.py")).read()
exec(src[:src.index('OUT = {"window"')])                           # same frame, EMA features, filters and dedupe as the atlas
from analytics.engine import Store
from analytics import paths
st = Store.get(); LB = pd.read_parquet(paths.BARS, columns=["ticker", "d"]); LB["d"] = LB.d.astype(str)
pos = pd.Series(np.arange(len(LB)), index=pd.MultiIndex.from_arrays([LB.ticker.astype(str).to_numpy(), LB.d.to_numpy()])); pos = pos[~pos.index.duplicated()]
inner = E.type.str.startswith("I"); P = E[(inner & (E.fam_seq == 0)) | (~inner & (E.fam_seq == 1))]
R = P[P.type.isin(["O_RETEST1", "O_RETEST2"])].copy()
lr = pos.reindex(pd.MultiIndex.from_arrays([R.sym.astype(str).to_numpy(), R.d.to_numpy()])).to_numpy(); R = R[np.isfinite(lr)].copy(); lr = lr[np.isfinite(lr)].astype(np.int64)
m = np.zeros(st.N, bool); m[st.atom_rows("combo_sig:CONSO")] = True; R["conso"] = m[lr]
C = {"narrow (h ≤ 15.9 %)": R.height_pct <= 15.9, "close near level (past ≤ 3.5 %)": R.past_pct <= 0.035, "no run-up (ret20 ≤ 9.5 %)": R.ret20 <= 0.095,
     "EMA200 rising": R.turn200 > 0, "CONSO bar": R.conso, "price < $89": R.close < 89}
def s(x):
    yr = x.groupby(x.d.str[:4]).M2.mean()
    return dict(n=int(len(x)), days=int(x.d.nunique()), M2=round(float(x.M2.mean()), 2), med=round(float(x.M2.median()), 2), raw=round(float(x.R2.mean()), 2),
                win=round(float((x.R2 > 0).mean() * 100), 1), yrs=f"{int((yr > 0).sum())}/{len(yr)}")
out = {"all retests": s(R)}
for k, v in C.items():
    out[k] = s(R[v]); out["NOT " + k] = s(R[~v])
allm = np.ones(len(R), bool)
for k, v in C.items():
    allm &= v.to_numpy(); out["cum + " + k] = s(R[allm])
for k in C:
    mm = np.ones(len(R), bool)
    for k2, v2 in C.items():
        if k2 != k: mm &= v2.to_numpy()
    out["all but " + k] = s(R[mm])
json.dump(out, open(os.path.join(H, "COMBO_MINE.json"), "w"), indent=1, ensure_ascii=False)
for k, v in out.items(): print(f"{k:42}", v)
