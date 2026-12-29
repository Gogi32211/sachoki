import json,sys,numpy as np,pandas as pd
ROOT="/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0,ROOT+"/backend")
from analytics import paths
from analytics.engine import Store
st=Store.get(); N=st.N; tid=np.asarray(st.tid); day=np.asarray(st.day).astype(int)
fd=next(i for i,x in enumerate(st.days) if x>="2022-01-03")
keep=np.flatnonzero(day>=fd)
cols=["sym","d","eligible","band","atr_q"]+[f"{p}_{h}" for h in("h5","h10","h20","book60") for p in("R","A")]
O=pd.read_parquet(paths.OUTCOMES,columns=cols).iloc[keep].reset_index(drop=True); O["row"]=keep; O["d"]=O.d.astype(str).str[:10]
pos=np.full(N,-1); pos[keep]=np.arange(len(keep))
def at(n):
    r=np.asarray(st.atom_rows(n)); r=pos[r]; m=np.zeros(len(keep),bool); m[r[r>=0]]=True; return m
E={n:at(n) for n in st.idx if n.startswith("v4:x_edge_")}; O["edge"]=at("v4:x_edges_any")
for n,m in E.items(): O[n]=m
A=pd.read_parquet(f"{paths.LAKE if hasattr(paths,'LAKE') else '/Volumes/QUANT_RESEARCH/source_data/analytics_lake'}/row_score.parquet",columns=["sym","d","A"]); A["d"]=A.d.astype(str).str[:10]; A=A[A.d>="2022-01-03"].drop_duplicates(["sym","d"])
D=pd.read_parquet("data/days.parquet"); n0=len(D)
b=pd.read_csv("/Users/sachoki/.codex/visualizations/2026/12/21/01a29a90-665b-7912-b09c-b789a88ed5b2/AMD-359-breakouts.csv")
bx=set(); 
for s,x in zip(b.symbol,pd.to_datetime(b.break_date)):
    for k in range(0,16): bx.add((s,str((x+pd.Timedelta(days=k)).date())))
X=O[O.eligible].merge(A,on=["sym","d"],how="left").merge(D,on=["sym","d"],how="inner"); print("eligible",int(O.eligible.sum()),"joined",len(X),"A missing",round(X.A.isna().mean(),4),"dup",X.duplicated(["sym","d"]).sum())
X=X[X.A.notna()]; X=X[[k not in bx for k in zip(X.sym,X.d)]].reset_index(drop=True); X["yr"]=X.d.str[:4].astype(int)
pb=X.kind==2; X["g"]=np.select([pb&(X.n_red_ab>0)&X.reclaim,pb&(X.n_red_ab>0),pb&(X.n_grn_ab>0),pb],["PB red+reclaim","PB red, no reclaim","PB green only","PB no ABS"],"-")
X.loc[(X.kind==1)&(X.n_red_ab>0),"g"]="BREAK red"; X.loc[(X.kind==1)&(X.n_red_ab==0),"g"]="BREAK no red"
red=pb&(X.n_red_ab>0); non=pb&~red
dd=X.d.to_numpy(); rng=np.random.default_rng(3); ud=np.unique(dd); di=np.searchsorted(ud,dd); nb=len(ud)//20+1; B=rng.integers(0,nb,(1500,nb))
def ci(m,w,k):
    v=X[k].to_numpy(float); f=np.isfinite(v); a=np.zeros((4,nb))
    for j,q in enumerate((m&f,w&f)): a[2*j]=np.bincount(di[q]//20,v[q],nb); a[2*j+1]=np.bincount(di[q]//20,minlength=nb)
    z=a[:,B].sum(2); return a[0].sum()/a[1].sum()-a[2].sum()/a[3].sum(),np.percentile(z[0]/z[1]-z[2]/z[3],[2.5,97.5])
def line(n,m):
    q=X[m]; return f"{n:34s} n {len(q):6d} | R20 win {(q.R_h20.dropna()>0).mean()*100:4.1f}% med {q.R_h20.median():5.2f} mean {q.R_h20.mean():5.2f} | A5 {q.A_h5.mean():+.2f} A10 {q.A_h10.mean():+.2f} A20 {q.A_h20.mean():+.2f} Book {q.A_book60.mean():+.2f}"

D=D.sort_values(["sym","d"]).reset_index(drop=True); m=D.groupby("sym").lo.transform(lambda z:z.rolling(10).min().shift(1)); D["m"]=m
ix=np.arange(len(D))-D.k.clip(lower=0).to_numpy(); D["base"]=(D.lev/D.m.to_numpy()[ix]-1)*100; D["near"]=(D.cl/D.lev-1)*100
X=X.merge(D[["sym","d","base","near"]],on=["sym","d"],how="left"); al=pd.Series(True,index=X.index); hi=X.A>=20
def cmp(n,a,w): 
    print(line(n+" RED",a)); print(line(n+" other",w)); print("    diff",{k:"%.2f [%.2f,%.2f]"%((lambda t:(t[0],*t[1]))(ci(a.to_numpy(),w.to_numpy(),k))) for k in("A_h10","A_h20","A_book60")})
print("base width pct",X.base[pb].quantile([.1,.25,.5,.75]).round(1).tolist())
tight=X.base<=X.base[pb].quantile(.25); nr=X.near<=2; wr=(X.g=="PB red+reclaim")
print("picture n",int((wr&tight&nr).sum()),"A>=20 %",round(hi[wr&tight&nr].mean()*100,2),"edge%",round(X.edge[wr&tight&nr].mean()*100,1))
cmp("tight base",red&tight,non&tight); cmp("near level<=2%",red&nr,non&nr); cmp("PICTURE tight+near, reclaim",wr&tight&nr,non&tight&nr)
cmp("PICTURE + EDGE",wr&tight&nr&X.edge,non&tight&nr&X.edge)
ar=X.n_red>0; print("ANY red ABS day share",round(ar.mean()*100,1),"A mean",round(X.A[ar].mean(),1),round(X.A[~ar].mean(),1),"A20%",round(hi[ar].mean()*100,1),round(hi[~ar].mean()*100,1),"edge%",round(X.edge[ar].mean()*100,1),round(X.edge[~ar].mean()*100,1))
cmp("ANYWHERE",ar,~ar); cmp("ANYWHERE A>=20",ar&hi,~ar&hi); cmp("ANYWHERE EDGE",ar&X.edge,~ar&X.edge); cmp("ANYWHERE EDGE&A>=20",ar&X.edge&hi,~ar&X.edge&hi)
