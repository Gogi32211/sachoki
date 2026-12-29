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
print("\n1) A score + EDGE by group"); T=X.groupby("g").agg(n=("A","size"),A_mean=("A","mean"),A20=("A",lambda s:(s>=20).mean()*100),edge=("edge",lambda s:s.mean()*100)); T.loc["ALL"]=[len(X),X.A.mean(),(X.A>=20).mean()*100,X.edge.mean()*100]; print(T.round(1).to_string())
red=pb&(X.n_red_ab>0); non=pb&~red
print("\n2) edges: share% on red PB vs other PB vs all (n_red>=60)"); r=[]
for n in E:
    k=int((X[n]&red).sum())
    if k>=60: r.append((n[10:],k,X[n][red].mean()*100,X[n][non].mean()*100,X[n].mean()*100))
r=pd.DataFrame(r,columns=["edge","n_red","red%","otherPB%","all%"]); r["lift_vs_PB"]=r["red%"]/r["otherPB%"]; r["lift_vs_all"]=r["red%"]/r["all%"]; print(r.sort_values("lift_vs_PB",ascending=False).round(2).to_string())
dd=X.d.to_numpy(); rng=np.random.default_rng(3); ud=np.unique(dd); di=np.searchsorted(ud,dd); nb=len(ud)//20+1; B=rng.integers(0,nb,(1500,nb))
def ci(m,w,k):
    v=X[k].to_numpy(float); f=np.isfinite(v); a=np.zeros((4,nb))
    for j,q in enumerate((m&f,w&f)): a[2*j]=np.bincount(di[q]//20,v[q],nb); a[2*j+1]=np.bincount(di[q]//20,minlength=nb)
    z=a[:,B].sum(2); return a[0].sum()/a[1].sum()-a[2].sum()/a[3].sum(),np.percentile(z[0]/z[1]-z[2]/z[3],[2.5,97.5])
def line(n,m):
    q=X[m]; return f"{n:34s} n {len(q):6d} | R20 win {(q.R_h20.dropna()>0).mean()*100:4.1f}% med {q.R_h20.median():5.2f} mean {q.R_h20.mean():5.2f} | A5 {q.A_h5.mean():+.2f} A10 {q.A_h10.mean():+.2f} A20 {q.A_h20.mean():+.2f} Book {q.A_book60.mean():+.2f}"
print("\n3) outcomes"); al=pd.Series(True,index=X.index); print(line("ALL",al))
for g in T.index[:-1]: print(line(g,X.g==g))
print("\n4) PB cells: red vs no-red, by EDGE x A20"); hi=X.A>=20
for n,c in(("all PB",al),("EDGE",X.edge),("no EDGE",~X.edge),("A>=20",hi),("A<20",~hi),("EDGE & A>=20",X.edge&hi),("EDGE & A<20",X.edge&~hi),("noEDGE & A>=20",~X.edge&hi),("noEDGE & A<20",~X.edge&~hi)):
    a=red&c; w=non&c; print(line(n+" RED",a)); print(line(n+" other",w)); print("    diff",{k:"%.2f [%.2f,%.2f]"%((lambda t:(t[0],*t[1]))(ci(a.to_numpy(),w.to_numpy(),k))) for k in("A_h10","A_h20","A_book60")})
rr=(X.g=="PB red+reclaim").to_numpy(); print("reclaim vs not",{k:ci(rr,(X.g=="PB red, no reclaim").to_numpy(),k) for k in("A_h20","A_book60")})
print("red-other by year Book:",{int(y):round(X.A_book60[red&(X.yr==y)].mean()-X.A_book60[non&(X.yr==y)].mean(),2) for y in range(2022,2027)},"| EDGE:",{int(y):round(X.A_book60[red&X.edge&(X.yr==y)].mean()-X.A_book60[non&X.edge&(X.yr==y)].mean(),2) for y in range(2022,2027)})
print("days/tickers red PB",X.d[red].nunique(),X.sym[red].nunique()); print("5) per edge: red vs other PB, Book")
for n in E:
    a=(red&X[n]);w=(non&X[n])
    if a.sum()>=150: t=ci(a.to_numpy(),w.to_numpy(),"A_book60"); print(n[10:],int(a.sum()),int(w.sum()),round(X.A_book60[a].mean(),2),round(X.A_book60[w].mean(),2),"diff %.2f [%.2f,%.2f]"%(t[0],*t[1]))
print(line("A10+ quint",hi)); 
for lo,hh in((-9,5),(5,10),(10,15),(15,20),(20,60)):
    c=(X.A>=lo)&(X.A<hh); print(line(f"RED A[{lo},{hh})",red&c)); print(line(f"other A[{lo},{hh})",non&c))
