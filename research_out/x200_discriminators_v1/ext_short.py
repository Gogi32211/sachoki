import sys, numpy as np, pandas as pd
from numba import njit
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
B = pd.read_parquet(paths.BARS, columns=["open", "high", "close", "rsi_14"]); o, h, c, rsi = (B[k].to_numpy(float) for k in ("open", "high", "close", "rsi_14")); del B
@njit(cache=False)
def ema(c, tid, span):
    n = len(c); out = np.full(n, np.nan); a = 2.0 / (span + 1); cnt = 0; e = 0.0
    for i in range(n):
        if i == 0 or tid[i] != tid[i - 1]: cnt = 0
        e = c[i] if cnt == 0 else a * c[i] + (1 - a) * e; cnt += 1
        if cnt >= 220: out[i] = e
    return out
@njit(cache=False)
def short20(o, h, c, tid, stop):
    # short at open t+1, hard stop at +stop above entry (intrabar high), else cover at close t+20
    n = len(c); out = np.full(n, np.nan); hit = np.zeros(n, np.bool_)
    for i in range(n - 20):
        if tid[i + 20] != tid[i] or o[i + 1] <= 0: continue
        e = o[i + 1]; r = np.nan
        for k in range(i + 1, i + 21):
            if h[k] >= e * (1 + stop): r = -stop; hit[i] = True; break
        if r != r: r = (e - c[i + 20]) / e
        out[i] = r * 100
    return out, hit
e89, e200 = ema(c, tid, 89), ema(c, tid, 200)
samep = np.r_[False, tid[1:] == tid[:-1]]
X200 = samep & (c > e200) & (np.r_[np.nan, c[:-1]] <= np.r_[np.nan, e200[:-1]]); P89 = (o < e89) & (c > e89)
atrq = np.asarray(st.dense_arr("C:atrq")); r20q = np.asarray(st.dense_arr("P:ret20")); e50q = np.asarray(st.dense_arr("P:e50"))
EXT = (rsi > 70) | (atrq == 4) | (r20q == 4) | (e50q == 4)
EXT2 = ((rsi > 70).astype(int) + (atrq == 4) + (r20q == 4) + (e50q == 4)) >= 3
S15, HIT = short20(o, h, c, tid, 0.15)
COST = 0.30 + 3.0 * 20 / 252   # 15 bp each side + 3 %/yr general-collateral borrow (HTB names cost far more)
U = elig & np.isfinite(S15)
G = {"random short (all bars)": np.ones(N, bool), "X200": X200, "X200 + any extension": X200 & EXT, "X200 + ≥3 extension marks": X200 & EXT2,
     "P89": P89, "P89 + RSI>70": P89 & (rsi > 70), "P89 + ≥3 extension marks": P89 & EXT2}
for g, m in G.items():
    for pn, P in (("2004-12", yr <= 2012), ("2013-21", (yr >= 2013) & (yr <= 2021)), ("2022-26", yr >= 2022)):
        a = np.flatnonzero(m & U & P); s = S15[a] - COST
        if len(a) < 100: print(g, pn, "n", len(a)); continue
        ys = pd.Series(s).groupby(yr[a]).mean()
        print(f"{g:28} {pn} n={len(a):8} short net mean {s.mean():+.2f} med {np.median(s):+.2f} win {(s > 0).mean()*100:4.1f}% PF {s[s>0].sum()/-s[s<=0].sum():.2f} stop15 {HIT[a].mean()*100:4.1f}% yrs>0 {(ys > 0).sum()}/{len(ys)}")
