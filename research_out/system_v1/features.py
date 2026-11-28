"""SYSTEM_V1 — candidate builder (NO outcomes read: no h-returns, no A2, no exit simulation).
Writes data/cands.parquet: lake row (Analytics lake bars_1d = the REGIME_EXPO_V1 frame), date, kind ∈ {E1, CF_UP, CF_DOWN}.
  E1      = earnings reaction session R (earn_timing.parquet, timing_class HIGH) mapped by (ticker as of the event, R) to the lake's
            (sym, d); AR = (close_R / close_{R−1} − 1 − SPY same-day return) / ATR%_{R−1} >= 2.9523 (EARN_E123_V1 cut, frozen on its
            2013-18 MINE variables); Book21.ok; one event per row
  CF_*    = 🧊Coil-Floor fires: lake atoms EDGE:🧊Coil-Floor (hist) and EDGEP:🧊CF (prod); UP when SPY close > SPY EMA200 (span 200)
            on the fire day (backend/spy_regime.py definition), else DOWN
usage: backend/.venv/bin/python research_out/system_v1/features.py"""
import os, sys, json, gzip, glob, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, os.path.join(ROOT, "research_out", "protocol_v2"))
import numpy as np, pandas as pd
from analytics import paths
from analytics.engine import Store
from book2 import Book21
from spy_regime import spy_up_flags
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
AR_CUT = 2.9523
st = Store.get(); days = np.asarray(st.days).astype(str); N = st.N
bk = Book21(first="2004-01-02", last=str(days[-1]), hist=paths.BARS); assert bk.n == N
tk, D, c = bk.tk, bk.D, bk.c
same_prev = np.r_[False, tk[1:] == tk[:-1]]
px = {}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            px[os.path.basename(p)[:10]] = r["c"]; break
spy = pd.Series(px).sort_index(); log("SPY closes", len(spy), spy.index[0], spy.index[-1])
Dprev = np.r_[np.array([""], dtype=object), D[:-1]]
spy_r = spy.reindex(D).to_numpy() / spy.reindex(Dprev).to_numpy() - 1
cp = np.r_[np.nan, c[:-1]]; atr_prev = np.r_[np.nan, bk.atrp[:-1]]
AR = np.where(same_prev, (c / cp - 1 - spy_r) / atr_prev, np.nan)
E = pd.read_parquet(os.path.join(ROOT, "research_out", "earn_stage0_v1", "data", "earn_timing.parquet"))
E = E[E.timing_class == "HIGH"].copy(); E["R"] = E.reaction_session.astype(str)
key = pd.Series(np.arange(N), index=pd.MultiIndex.from_arrays([bk.B.sym.astype(str).to_numpy(), D]))
key = key[~key.index.duplicated()]
E["r"] = key.reindex(pd.MultiIndex.from_arrays([E.ticker_asof_event.astype(str).to_numpy(), E.R.to_numpy()])).to_numpy()
log("HIGH events", len(E), "mapped", int(E.r.notna().sum()), "by year", E.r.notna().groupby(E.R.str[:4]).mean().round(3).to_dict())
r = E.r.dropna().astype(np.int64).unique()
r = r[np.isfinite(AR[r]) & bk.ok[r] & (AR[r] >= AR_CUT)]
e1 = pd.DataFrame({"row": r, "d": D[r], "kind": "E1", "ar": AR[r]})
f = spy_up_flags(); up = lambda rows: pd.Series(D[rows]).map(f).fillna(False).to_numpy(bool)
cf = np.unique(np.r_[st.atom_rows("EDGE:🧊Coil-Floor"), st.atom_rows("EDGEP:🧊CF")]).astype(np.int64)
cf = cf[bk.ok[cf]]
cfd = pd.DataFrame({"row": cf, "d": D[cf], "kind": np.where(up(cf), "CF_UP", "CF_DOWN"), "ar": np.nan})
C = pd.concat([e1, cfd], ignore_index=True).sort_values(["d", "kind", "row"]).reset_index(drop=True)
assert not C.duplicated(["row", "kind"]).any()
C.to_parquet(f"{H}/data/cands.parquet", index=False)
cnt = C.groupby([C.d.str[:4], "kind"]).size().unstack(fill_value=0)
log("candidates by year\n" + cnt.to_string())
json.dump({"rows": int(len(C)), "by_kind": C.kind.value_counts().to_dict(), "e1_overlap_cf_rows": int(len(set(e1.row) & set(cf))),
           "by_year": cnt.to_dict(orient="index")}, open(f"{H}/data/cands_census.json", "w"), indent=1)
log("end")
