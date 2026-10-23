"""Diagnostic for the W_LS inversion (descriptive, k=0): is it the window (regime) or the production model?
- ls_base (ATR/price/RSI baseline) spread in W_LS
- a MINE-only model (train 2021-10..2023-12, horizon inside) — the research configuration — scored on 2024-01..2026-07-20
- month-by-month spreads"""
import os, sys, json, warnings; warnings.filterwarnings("ignore")
import numpy as np, pandas as pd, lightgbm as lgb
R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
import layer_score as L
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "run.py")).read().split("# scores")[0].replace("cache=True", "cache=False"))   # bars, trail_ret, ok
band = np.where(c >= 89, "89+", np.where(c >= 21, "21-89", "8-21"))
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
C = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
cm = C.groupby(["d", "b", "q"]).r.mean()
Bf = L.load_bars("2021-06-01"); assert len(Bf) == n and (Bf.ticker.to_numpy() == tk).all() and (Bf.d.to_numpy() == D).all()
hz = np.minimum(np.arange(n) + 61, ends_of) - 1
rows = np.flatnonzero(ok)
ret = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in rows]) * 100
adj = ret - cm.reindex(pd.MultiIndex.from_arrays([D[rows], band[rows], aq(rows)])).to_numpy()
meta = json.load(open(L.META))
X, _ = L.build_features(Bf, rows, vocab=meta["vocab"]); feats = meta["features"]
mine = (D[rows] >= "2021-10-01") & (D[hz][rows] <= "2023-12-31") & np.isfinite(adj)
tr = np.flatnonzero(mine); tr = tr[np.random.default_rng(7).random(len(tr)) < 0.5]
y = np.clip(adj, -30, 100)
mm = lgb.LGBMRegressor(**L.PARAMS).fit(X.iloc[tr][feats], y[tr]); mb = lgb.LGBMRegressor(**L.PARAMS).fit(X.iloc[tr][L.BASE], y[tr])
P = pd.DataFrame({"d": D[rows], "adj": adj, "mine_full": mm.predict(X[feats]), "mine_base": mb.predict(X[L.BASE]),
                  "prod_full": lgb.Booster(model_file=L.MODEL).predict(X[feats]), "prod_base": lgb.Booster(model_file=L.BASE_MODEL).predict(X[L.BASE])})
P = P[P.adj.notna()]


def spread(G, col):
    r = G.groupby("d")[col].rank(pct=True); return G.adj[r > 0.8].mean() - G.adj[r <= 0.2].mean()


cols = ["mine_full", "mine_base", "prod_full", "prod_base"]
print("window                         " + "  ".join(f"{x:>10s}" for x in cols) + "   (prod = IN-SAMPLE before 2026-04-23)")
for name, m in (("VERIFY 2024", P.d.str[:4] == "2024"), ("VERIFY 2025", P.d.str[:4] == "2025"), ("2026-01..04-22", (P.d >= "2026-01-01") & (P.d < "2026-04-23")),
                ("W_LS 04-23..07-20", P.d >= "2026-04-23")):
    G = P[m]; print(f"{name:30s} " + "  ".join(f"{spread(G, x):+10.2f}" for x in cols))
G = P[P.d >= "2026-04-23"]
for mo, H in G.groupby(G.d.str[:7]):
    print(f"  {mo}  n {len(H):6d}  " + "  ".join(f"{spread(H, x):+10.2f}" for x in cols))
print("W_LS rank-corr mine_full~prod_full (median daily):", round(G.groupby("d").apply(lambda g: g.mine_full.rank().corr(g.prod_full.rank())).median(), 3))
