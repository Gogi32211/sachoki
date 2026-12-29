"""RED_ABS_DESC (user 2026-12-23: no 20-year run; how does the red 15m ABS relate to our Edges and the A score) — DESCRIPTIVE, 2022-26.
Per symbol-day from bars_from_1m/15m. ABS = vabs_engine bucket jump >= 2 (20-bar mean/std). Bin 0 (09:30 bar) is ignored: volume always jumps there.
Level L = max high of the 10 sessions before the breakout day. Breakout = daily close > L (first one while no breakout is active).
Pullback day = 1..10 sessions after the breakout, no close <= L since, close below the highest close since the breakout, day low within the run.
red_pb = pullback day with a red ABS bar closing above L; reclaim = later 15m close the same day >= the ABS bar's open."""
import os, sys, glob, numpy as np, pandas as pd
from multiprocessing import Pool
ROOT="/Users/sachoki/Desktop/sachoki-desktop"; SRC="/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/15m"
def absflag(v):
    s=pd.Series(v); m=s.rolling(20,min_periods=1).mean().to_numpy(); sd=s.rolling(20,min_periods=1).std().fillna(0).to_numpy()
    lo=np.maximum(m-sd,0); up=m+sd
    b=np.where(v<lo,0,np.where(v<m,1,np.where(v<up,2,np.where(v<up+m,3,4)))).astype(int)
    p=np.r_[0,b[:-1]]; return b-p>=2
def one(f):
    sym=os.path.basename(f)[:-8]
    try: x=pd.read_parquet(f)
    except Exception: return None
    x=x[(x.volume>0)].sort_values(["day","b"]).reset_index(drop=True)
    if len(x)<400: return None
    a=absflag(x.volume.to_numpy(float)); o,h,l,c=(x[k].to_numpy(float) for k in("open","high","low","close"))
    red=a&(c<o)&(x.b.to_numpy()>0); grn=a&(c>o)&(x.b.to_numpy()>0)
    day=x.day.to_numpy(); st=np.flatnonzero(np.r_[True,day[1:]!=day[:-1]]); en=np.r_[st[1:],len(x)]; n=len(st)
    H=np.maximum.reduceat(h,st); Lw=np.minimum.reduceat(l,st); C=c[en-1]
    rows=[]; bk=-1; lev=np.nan; top=np.nan
    for i in range(n):
        s,e=st[i],en[i]; L10=H[i-10:i].max() if i>=10 else np.nan
        kind=0; lv=np.nan; k=-1
        if bk>=0:
            k=i-bk
            if C[i]<=lev or k>10: bk=-1; k=-1
            else:
                lv=lev; kind=2 if C[i]<top else 3; top=max(top,C[i])
        if bk<0 and i>=10 and C[i]>L10: bk=i; lev=L10; top=C[i]; kind=1; lv=L10; k=0
        r=np.flatnonzero(red[s:e])+s; g=np.flatnonzero(grn[s:e])+s
        ra=r[c[r]>lv] if lv==lv else r[:0]; ga=g[c[g]>lv] if lv==lv else g[:0]
        rec=False
        if len(ra): rec=bool((c[ra[0]+1:e]>=o[ra[0]]).any())
        rows.append((sym,day[s],e-s,kind,k,lv,len(r),len(g),len(ra),len(ga),rec,Lw[i],C[i]))
    return pd.DataFrame(rows,columns=["sym","d","nb","kind","k","lev","n_red","n_grn","n_red_ab","n_grn_ab","reclaim","lo","cl"])
if __name__=="__main__":
    sys.path.insert(0,f"{ROOT}/backend"); from vabs_engine import compute_vabs
    x=pd.read_parquet(f"{SRC}/AMD.parquet"); y=compute_vabs(x.copy()); col=[q for q in y.columns if "abs" in q.lower()]; print(col)
    cc="abs_sig" if "abs_sig" in y else [q for q in col if q in("abs","sig_abs","ABS")][0]
    print("parity AMD",(y[cc].astype(bool).to_numpy()==absflag(x.volume.to_numpy(float))).mean(),flush=True)
    fs=sorted(glob.glob(f"{SRC}/*.parquet"))
    with Pool(4) as p: R=[r for r in p.imap_unordered(one,fs,chunksize=40) if r is not None]
    d=pd.concat(R,ignore_index=True); os.makedirs("data",exist_ok=True); d.to_parquet("data/days.parquet"); print(d.shape,d.sym.nunique(),d.d.min(),d.d.max(),d.kind.value_counts().to_dict(),d.duplicated(["sym","d"]).sum())
