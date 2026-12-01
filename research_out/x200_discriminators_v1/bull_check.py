"""BULL check (descriptive, 2026-12-01): (P89 or X200 on t) & any of v4 {lead_lag, lead_g3, uf_edge_atm, uf_dr_z2g, uf_edge_t3rs} in
t-5..t, vs the same events without. h20 market-excess + raw win/PF, full + liquid-500, by era, years."""
import sys, numpy as np, pandas as pd
from numba import njit
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
B = pd.read_parquet(paths.BARS, columns=["open", "close", "avg_vol_20d"]); o, c, av = (B[k].to_numpy(float) for k in ("open", "close", "avg_vol_20d")); del B
@njit(cache=False)
def ema(c, tid, span):
    n = len(c); out = np.full(n, np.nan); a = 2.0 / (span + 1); cnt = 0; e = 0.0
    for i in range(n):
        if i == 0 or tid[i] != tid[i - 1]: cnt = 0
        e = c[i] if cnt == 0 else a * c[i] + (1 - a) * e; cnt += 1
        if cnt >= 220: out[i] = e
    return out
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
e89, e200 = ema(c, tid, 89), ema(c, tid, 200); samep = np.r_[False, tid[1:] == tid[:-1]]
EV = ((o < e89) & (c > e89)) | (samep & (c > e200) & (np.r_[np.nan, c[:-1]] <= np.r_[np.nan, e200[:-1]]))
buf = np.zeros(N, bool)
for nm in ("v4:lead_lag", "v4:lead_g3", "v4:uf_edge_atm", "v4:uf_dr_z2g", "v4:uf_edge_t3rs"):
    if nm in st.idx: buf[st.atom_rows(nm)] = True
    else: print("missing", nm)
W = buf.copy()
for k in range(1, 6):
    sh = np.r_[np.zeros(k, bool), buf[:-k]]; same = np.r_[np.zeros(k, bool), tid[k:] == tid[:-k]]; W |= sh & same
r20 = fwd(o, c, tid, 20); U = elig & np.isfinite(r20)
n_ = np.bincount(day[U], minlength=nd); s_ = np.bincount(day[U], r20[U], minlength=nd); EX = r20 - np.divide(s_, n_, out=np.full(nd, np.nan), where=n_ > 0)[day]
rk = pd.Series(c * av).where(U).groupby(day).rank(ascending=False, method="first").to_numpy(); UL = U & (rk <= 500)
for un, UU in (("all", U), ("liquid500", UL)):
    for g, m in (("BULL (event + booster)", EV & W), ("event without booster", EV & ~W), ("all bars", np.ones(N, bool))):
        for pn, P in (("2004-12", yr <= 2012), ("2013-21", (yr >= 2013) & (yr <= 2021)), ("2022-26", yr >= 2022)):
            a = np.flatnonzero(m & UU & P); r = r20[a]; x = EX[a]
            if len(a) < 30: print(un, g, pn, "n", len(a)); continue
            ys = pd.Series(x).groupby(yr[a]).mean()
            print(f"{un:9} {g:24} {pn} n={len(a):8} tk={len(np.unique(tid[a])):5} vsM {x.mean():+.2f} med {np.median(r):+.2f} win {(r>0).mean()*100:4.1f} PF {r[r>0].sum()/-r[r<=0].sum():.2f} yrs>0 {(ys>0).sum()}/{len(ys)}")
