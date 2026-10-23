"""LS_LAYER_MONTHS — descriptive (k=0): each LS layer ALONE, trained on horizons <= 2025-12-31, spread by month 2026-01..07 (user 2026-10-23 "eseti cxrili gamikete LS is yvela komponentze")."""
import os, sys, json, time, hashlib, warnings; warnings.filterwarnings("ignore")
import numpy as np, pandas as pd, lightgbm as lgb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
import layer_score as L
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; rng = np.random.default_rng(20261023); Q = 2.5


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


B = L.load_bars("2021-06-01"); n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy()
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; ends_of = np.repeat(ends, ends - starts)
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
hz = np.minimum(np.arange(n) + 61, ends_of) - 1
ok = L.liquid_mask(B) & (D >= "2021-10-01") & (D <= "2026-07-20") & (np.arange(n) + 61 < ends_of)
band = np.where(c >= 89, "89+", np.where(c >= 21, "21-89", "8-21"))
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
C = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
cm = C.groupby(["d", "b", "q"]).r.mean()
# training rows also include bars whose horizon is truncated by a delisting (as in production); ok requires a full horizon,
# so use the production rule for training: liquid, horizon end date <= cut
liq = L.liquid_mask(B) & (D >= "2021-10-01") & (np.arange(n) + 2 < ends_of)
rows = np.flatnonzero(liq & ((D[hz] <= "2025-12-31") | ok))
ret = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in rows]) * 100
adj = ret - cm.reindex(pd.MultiIndex.from_arrays([D[rows], band[rows], aq(rows)])).to_numpy()
meta = json.load(open(L.META)); feats = meta["features"]
X, _ = L.build_features(B, rows, vocab=meta["vocab"]); log("features", X.shape)
y = np.clip(adj, -30, 100); fin = np.isfinite(adj)





lay = lambda x: "ATR/price/RSI" if x in ("atr_r", "logc", "rsi") else "physics" if x.startswith("phys") else "VOL7" if x.startswith("v7_") else "UDN★V" if x.startswith("lb_") else "L-VX" if x.startswith("lv_") else "OVD" if x.startswith("ov_") else "T/Z/L"
GROUPS = {g: [x for x in feats if lay(x) == g] for g in ["ATR/price/RSI", "physics", "VOL7", "UDN★V", "L-VX", "OVD", "T/Z/L"]}
GROUPS["ALL (LS)"] = feats
m = fin & (D[rows] >= "2021-10-01") & (D[hz][rows] <= "2025-12-31")
tr = np.flatnonzero(m); tr = tr[np.random.default_rng(7).random(len(tr)) < 0.5]
test = fin & ok[rows] & (D[rows] >= "2026-01-01") & (D[rows] <= "2026-07-20"); T = np.flatnonzero(test)
P = pd.DataFrame({"d": D[rows][T], "adj": adj[T]})
for g, fs in GROUPS.items():
    P[g] = lgb.LGBMRegressor(**L.PARAMS).fit(X.iloc[tr][fs], y[tr]).predict(X.iloc[T][fs]); log(g, len(fs), "features")
def spr(G, col):
    r = G.groupby("d")[col].rank(pct=True); return G.adj[r > 0.8].mean() - G.adj[r <= 0.2].mean()
def boot(G, col, nb=1000):
    days, di = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy(); nd = len(days)
    r = G.groupby("d")[col].rank(pct=True).to_numpy(); t = r > 0.8; b = r <= 0.2
    S = [np.bincount(di, x * t, nd), np.bincount(di, t.astype(float), nd), np.bincount(di, x * b, nd), np.bincount(di, b.astype(float), nd)]
    I = rng.integers(0, nd, (nb, nd)); s = S[0][I].sum(1) / S[1][I].sum(1) - S[2][I].sum(1) / S[3][I].sum(1)
    return np.percentile(s, [2.5, 97.5])
months = sorted(P.d.str[:7].unique())
print("\nlayer            n_feat  " + "  ".join(f"{m_[5:]:>6s}" for m_ in months) + "   2026 all [95% CI]")
for g, fs in GROUPS.items():
    row = [spr(P[P.d.str[:7] == m_], g) for m_ in months]; ci = boot(P, g)
    print(f"{g:16s} {len(fs):6d}  " + "  ".join(f"{v:+6.2f}" for v in row) + f"   {spr(P, g):+.2f} [{ci[0]:+.2f},{ci[1]:+.2f}]")
print("\nmedian daily rank-corr between layer predictions (2026):")
C_ = pd.DataFrame({g: P.groupby("d").apply(lambda q: q[g].rank().corr(q["physics"].rank())).median() for g in GROUPS}, index=["~physics"]).round(2)
print(C_.to_string())
