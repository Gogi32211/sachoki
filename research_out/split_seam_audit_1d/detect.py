"""1D split-seam detector on the app DB (read-only). Corporate-action signature, not a gap threshold:
 gap open_t/close_{t-1} within 7 % of 1/k (forward k:1) or k (reverse 1:k), k from common split factors,
 share-volume ratio (median t..t+4 / median t-20..t-1) consistent with k (×/÷ 4), dollar-volume ratio within ×/÷ 4.
Confirmation: the research stitched frame (one download, one basis) shows NO such jump on that date."""
import duckdb, numpy as np, pandas as pd, sys, time
t0=time.time()
OUT=sys.argv[1]
c=duckdb.connect(sys.argv[2] if len(sys.argv)>2 else "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb",read_only=True)
B=c.execute("select universe,ticker,date,open,close,volume from bars where universe<>'index' order by universe,ticker,date").fetchdf()
print("rows",len(B),f"{time.time()-t0:.0f}s",flush=True)
dup=B.duplicated(["universe","ticker","date"]).sum(); print("dup",dup)
K=np.array([2,3,4,5,6,7,8,10,12,15,20,25,30,40,50,100],float)
u=B.universe.to_numpy(); tk=B.ticker.to_numpy(); o=B.open.to_numpy(float); cl=B.close.to_numpy(float); v=B.volume.to_numpy(float)
same=np.r_[False,(tk[1:]==tk[:-1])&(u[1:]==u[:-1])]
g=np.full(len(B),np.nan); g[1:]=o[1:]/cl[:-1]; g[~same]=np.nan
cand=np.flatnonzero(np.isfinite(g)&((g<0.55)|(g>1.8)))
print("big gaps",len(cand),flush=True)
rows=[]
for i in cand:
    gi=g[i]
    if gi<1:
        k=K[np.argmin(np.abs(gi*K-1))]; err=abs(gi*k-1); kind="fwd"; exp_sr=k
    else:
        k=K[np.argmin(np.abs(gi/K-1))]; err=abs(gi/k-1); kind="rev"; exp_sr=1/k
    if err>0.07: continue
    # chain bounds
    a=i
    while a>0 and same[a] and i-a<20: a-=1
    b=i
    while b+1<len(B) and same[b+1] and b-i<4: b+=1
    vb=np.median(v[a:i]) if i>a else np.nan; va=np.median(v[i:b+1])
    sr=va/vb if vb and vb>0 else np.nan
    dr=sr*gi if np.isfinite(sr) else np.nan
    rows.append((u[i],tk[i],str(B.date.iat[i])[:10],kind,k,round(gi,4),round(err,3),round(sr,2) if np.isfinite(sr) else None,
                 round(dr,2) if np.isfinite(dr) else None, int(i-np.flatnonzero(~same[:i+1])[-1])))
S=pd.DataFrame(rows,columns=["universe","ticker","date","kind","k","gap","err","sr","dr","bars_before"])
S["vol_ok"]=(S.sr/np.where(S.kind=="fwd",S.k,1/S.k)).between(0.25,4)&S.dr.between(0.25,4)
print("integer-gap candidates",len(S),"vol-consistent",int(S.vol_ok.sum()),flush=True)
# stitched confirmation
st=pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet",columns=["ticker","d","open","close"])
st["d"]=st.d.astype(str); st=st.sort_values(["ticker","d"])
st["pc"]=st.groupby("ticker").close.shift(1); st["g"]=st.open/st.pc
sg=st.set_index(["ticker","d"]).g
last_st=st.d.max()
S["st_gap"]=[sg.get((t,d),np.nan) for t,d in zip(S.ticker,S.date)]
S["confirm"]=np.where(S.date>last_st,"after_stitched",
              np.where(S.st_gap.isna(),"not_in_stitched",
              np.where(S.st_gap.between(0.8,1.25),"BASIS_SEAM","real_gap")))
S.to_csv(OUT,index=False)
print("stitched last",last_st)
print(S.groupby(["vol_ok","confirm"]).size())
print(f"{time.time()-t0:.0f}s")
