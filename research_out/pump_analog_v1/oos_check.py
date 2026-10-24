import sys; sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import numpy as np, pandas as pd, pump_analog as P
df = P._features(P._load())
pu = df[(df.ret1 >= P.PUMP_MIN) & (df.c >= P.MIN_PRICE) & (df.c * df.v >= P.MIN_DV) & df.atr_prev.notna()].copy()
pu["earn"] = P._earn_flags(pu); pu = pu[pu.has60].dropna(subset=P.FEATS + ["r60"]).reset_index(drop=True)
dates = np.array(sorted(df.d.unique())); pos = {d: i for i, d in enumerate(dates)}
pu["di"] = pu.d.map(pos)
rows = []
for d in sorted(pu.d[pu.d >= "2024-01-01"].unique()):
    T = pu[pu.d == d]; H = pu[pu.di <= pos[d] - 61]          # only pumps whose 60-session outcome was known on d
    mu, sd = H[P.FEATS].mean(), H[P.FEATS].std().replace(0, 1)
    for _, p in T.iterrows():
        pool = H[H.earn == p.earn]
        z = ((pool[P.FEATS] - mu) / sd).to_numpy(); zp = ((p[P.FEATS].astype(float) - mu) / sd).to_numpy()
        nb = pool.iloc[np.argsort(np.sqrt(((z - zp) ** 2).sum(1)))[:P.K]]
        rows.append(dict(i=p.name, d=d, earn=p.earn, pred_r20=nb.r20.median(), pred_gb=nb.giveback_half_20.mean(), pred_c=nb.more30_60.mean(),
                         base_r20=pool.r20.median(), r20=p.r20, gb=p.giveback_half_20, c=p.more30_60))
R = pd.DataFrame(rows); print("n", len(R), "days", R.d.nunique())
from scipy.stats import spearmanr
for a, b in (("pred_r20", "r20"), ("pred_gb", "gb"), ("pred_c", "c")):
    print(a, "→", b, "spearman", round(spearmanr(R[a], R[b]).statistic, 3), " by year", {y: round(spearmanr(g[a], g[b]).statistic, 3) for y, g in R.groupby(R.d.str[:4])})
R["q"] = R.groupby("earn").pred_r20.transform(lambda s: pd.qcut(s, 5, labels=False, duplicates="drop"))
print(R.groupby(["earn", "q"]).agg(n=("r20", "size"), pred=("pred_r20", "median"), real_r20_med=("r20", "median"), gave_back=("gb", "mean"), more30=("c", "mean")).round(3))
# day-clustered: per-day mean of (top quintile r20) - (bottom quintile r20)
print("---- audit")
V = pu.loc[R.i.to_numpy()].reset_index(drop=True); R = R.reset_index(drop=True)
assert (V.d.to_numpy() == R.d.to_numpy()).all() and np.allclose(V.r20.to_numpy(), R.r20.to_numpy())
print("ret1 > 200% share", round(float((V.ret1 > 2).mean()), 4), " r20 > +300% share", round(float((V.r20 > 3).mean()), 4), " r20 < -90%", round(float((V.r20 < -0.9).mean()), 4))
for f in P.FEATS: print(f"  single feature {f:10s} spearman vs r20 {spearmanr(V[f], V.r20).statistic:+.3f}")
V["pred"] = R.pred_r20; V["band"] = pd.cut(V.c, [0, 5, 8, 21, 89, 1e9], labels=["$2-5", "$5-8", "$8-21", "$21-89", "$89+"])
print("within band x earn:", {(str(b), e): (len(g), round(spearmanr(g.pred, g.r20).statistic, 3)) for (b, e), g in V.groupby(["band", "earn"], observed=True) if len(g) > 150})
print("within price band:", {str(b): (len(g), round(spearmanr(g.pred, g.r20).statistic, 3)) for b, g in V.groupby("band", observed=True)})
# residual after price level: rank-partial
from scipy.stats import rankdata
rp, rr, rl = rankdata(V.pred), rankdata(V.r20), rankdata(V.lprice)
res = lambda y, x: y - np.polyval(np.polyfit(x, y, 1), x)
print("partial spearman (pred vs r20 | price)", round(float(np.corrcoef(res(rp, rl), res(rr, rl))[0, 1]), 3))
# day-clustered top-vs-bottom quintile among non-earn pumps
N = V[~V.earn].copy(); N["q"] = pd.qcut(N.pred, 5, labels=False)
dd = N.groupby("d").apply(lambda g: g[g.q == 4].r20.mean() - g[g.q == 0].r20.mean()).dropna()
bs = [dd.sample(len(dd), replace=True, random_state=i).mean() for i in range(1000)]
print("day-clustered Q5-Q1 r20 (non-earn)", round(dd.mean(), 3), "CI", np.round(np.percentile(bs, [2.5, 97.5]), 3), "days", len(dd))
