"""Post-hoc check of H3 (after the sealed run): flat ETF counted as 0 (half each) vs left out; per ETF; without best 10 days. Not deciding."""
import numpy as np, pandas as pd
L = pd.read_parquet("data/trades_H3.parquet"); D = L.groupby(["d", "s"]).net.sum().unstack()
def bd(x, n=10000, mb=5, al=1/60, seed=20261223):
    x = np.asarray(x); N = len(x); r = np.random.default_rng(seed); I = np.empty((n, N), np.int32); I[:, 0] = r.integers(N, size=n); new = r.random((n, N)) < 1/mb; st = r.integers(N, size=(n, N))
    for j in range(1, N): I[:, j] = np.where(new[:, j], st[:, j], (I[:, j-1] + 1) % N)
    return np.percentile(x[I].mean(1), 100 * al)
for nm, s in (("sealed: flat left out", D.mean(axis=1)), ("half each: flat = 0", D.fillna(0).mean(axis=1)), ("QQQ", D.QQQ.dropna()), ("SPY", D.SPY.dropna())):
    for w, m in (("MINE", s.index < "2025"), ("VERIFY", s.index >= "2025")):
        x = s[m]; print(f"{nm:24s}{w:7s} days {len(x):4d} net {x.mean():+.4f} bound {bd(x):+.4f} median {x.median():+.3f} ex-best10 {x.sort_values().iloc[:-10].mean():+.4f} | years", x.groupby(x.index.str[:4]).mean().round(3).to_dict())
print(D.fillna(0).mean(axis=1).nlargest(6).round(2).to_dict())
