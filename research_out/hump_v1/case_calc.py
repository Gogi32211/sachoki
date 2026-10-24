import json, sys, numpy as np, pandas as pd
SP=sys.argv[1]; N=20
def series(T):
    R=json.load(open(f"{SP}/case_{T}.json")); d=pd.to_datetime([str(b["date"])[:10] for b in R]); c=np.array([float(b["close"]) for b in R])
    y=np.log(c); i=np.arange(N,dtype=float); Q,Rm=np.linalg.qr(np.vstack([np.ones(N),i,i*i]).T)
    v=np.full(len(c),np.nan); a=np.full(len(c),np.nan)
    for t in range(N-1,len(c)):
        p=Q.T@y[t-N+1:t+1]; b2=p[2]/Rm[2,2]; b1=(p[1]-Rm[1,2]*b2)/Rm[1,1]
        v[t]=(b1+2*b2*(N-1))*100; a[t]=2*b2*100          # %/day and %/day²
    return pd.DataFrame({"c":c,"v":v,"a":a},index=d)
out={}
for T,S in (("CAR","2026-03-01"),("MXL","2026-04-01"),("SNDK","2025-08-01")):
    df=series(T); P=df[df.index>=S]
    tp=P.c.idxmax(); vp=P.v[:tp].idxmax()
    # inflection = last + → − crossing of acceleration at or before the velocity peak
    pre=P[:vp]; cross=pre.index[(pre.a.shift(1)>0)&(pre.a<=0)]
    launch=P.index[(P.v>1.0)][0] if (P.v>1.0).any() else None
    td=lambda x,y: int(((P.index>x)&(P.index<=y)).sum())
    g=lambda x,y: (P.c[y]/P.c[x]-1)*100
    tot=np.log(P.c[tp]/P.c.iloc[0]); r=np.log(P.c).diff()
    top20=r[:tp].nlargest(20).sum()/tot*100
    print(f"{T}: start {P.index[0]:%Y-%m-%d} {P.c.iloc[0]:.2f} | launch (v>1%/day) {launch:%Y-%m-%d} at {P.c[launch]:.2f}"
          f" | velocity peak {vp:%Y-%m-%d}: v={P.v[vp]:.1f}%/day at {P.c[vp]:.2f} | price peak {tp:%Y-%m-%d} {P.c[tp]:.2f}"
          f" | velocity peak → price peak: {td(vp,tp)} sessions, +{g(vp,tp):.0f}% still to come | after peak: {g(tp,P.index[-1]):+.0f}% | "
          f"best 20 days = {top20:.0f}% of the whole log-gain (area)")
    out[T]=P
pd.to_pickle(out, f"{SP}/calc.pkl")
