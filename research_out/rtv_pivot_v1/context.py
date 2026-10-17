import numpy as np, pandas as pd, duckdb, sys
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
from numba import njit
S_=0.0015
@njit(cache=True)
def trail_ret(o, h, l, c, atrp, b, jend):
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan
    tr = atrp[b] * 12.0
    if not (tr == tr): return np.nan
    tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend)
    for q in range(b + 1, end):
        if q > b + 1 and o[q] <= hd: return o[q] / e - 1 - S_
        if l[q] <= hd: return -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - S_
        if l[q] <= ts: return ts / e - 1 - S_
    return c[end - 1] / e - 1 - S_
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr FROM bars WHERE universe<>'index'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n=len(B); tk=B.ticker.to_numpy(); starts=np.r_[0,np.flatnonzero(tk[1:]!=tk[:-1])+1]; ends=np.r_[starts[1:],n]; ends_of=np.repeat(ends,ends-starts)
o,h,l,c,atr=(B[x].to_numpy(float) for x in ("o","h","l","c","atr")); atrp=atr/c; D=B.d.to_numpy()
rng=np.random.default_rng(3); ph=np.concatenate([np.arange(s+rng.integers(40), e, 40) for s,e in zip(starts,ends)])
ph=ph[(D[ph]>="2024-01-01")&(D[ph]<="2026-07-20")&(ph+2<ends_of[ph])&np.isfinite(atrp[ph])]
r=np.array([trail_ret(o,h,l,c,atrp,i,ends_of[i]) for i in ph])*100; cl=c[ph]
for band,m in (("8-21",(cl>=8)&(cl<21)),("21-89",(cl>=21)&(cl<=89))):
    x=r[m]; x=x[np.isfinite(x)]; print(f"CONTEXT random-phase every-40th control VERIFY {band}: mean {x.mean():+.2f} med {np.median(x):+.2f} win {100*(x>0).mean():.1f}% n {len(x)}")
F=pd.read_parquet("fires.parquet"); V=F[(F.d>"2023-12-31")]
for band in ("8-21","21-89"):
    s=V[(V.band==band)&V.C]; print(f"PP+RTV raw VERIFY {band}: mean {s.ret.mean():+.2f} med {s.ret.median():+.2f} win {100*(s.ret>0).mean():.1f}% n {len(s)}")
    s=V[(V.band==band)&V.rtv]; print(f"RTV    raw VERIFY {band}: mean {s.ret.mean():+.2f} med {s.ret.median():+.2f} win {100*(s.ret>0).mean():.1f}% n {len(s)}")
