"""LS_PHYS_ONLY_CHECK — descriptive (k=0) OOS check before switching 🧩LS to physics-only features (user 2026-10-23 "LS shi mxolod fizika datove")."""
import os, sys, json, time, hashlib, warnings; warnings.filterwarnings("ignore")
import numpy as np, pandas as pd, lightgbm as lgb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
SEAL = "descriptive"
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
meta = json.load(open(L.META)); feats = [x for x in meta["features"] if x.startswith("phys")]; print("physics features", len(feats), feats)
X, _ = L.build_features(B, rows, vocab=meta["vocab"]); log("features", X.shape)
y = np.clip(adj, -30, 100); fin = np.isfinite(adj)


def fit(cut_lo, cut_hi):
    m = fin & (D[rows] >= cut_lo) & (D[hz][rows] <= cut_hi)
    tr = np.flatnonzero(m); tr = tr[np.random.default_rng(7).random(len(tr)) < 0.5]
    return (lgb.LGBMRegressor(**L.PARAMS).fit(X.iloc[tr][feats], y[tr]), lgb.LGBMRegressor(**L.PARAMS).fit(X.iloc[tr][L.BASE], y[tr]), len(tr))


ex_f, ex_b, n_ex = fit("2021-10-01", "2025-12-31"); log("EX26 trained on", n_ex)
mi_f, mi_b, n_mi = fit("2021-10-01", "2026-07-20"); log("PROD-phys trained on", n_mi)
test = fin & ok[rows] & (D[rows] >= "2026-01-01") & (D[rows] <= "2026-07-20")
T = np.flatnonzero(test); XT = X.iloc[T]
P = pd.DataFrame({"d": D[rows][T], "band": band[rows][T], "adj": adj[T],
                  "ex_full": ex_f.predict(XT[feats]), "ex_base": ex_b.predict(XT[L.BASE]),
                  "prodphys": mi_f.predict(XT[feats]), "prod_old": lgb.Booster(model_file=L.MODEL).predict(XT[json.load(open(L.META))["features"]])})
log(f"test bars {len(P)} · dates {P.d.nunique()}")


def parts(G, col):
    r = G.groupby("d")[col].rank(pct=True); return (r > 0.8).to_numpy(), (r <= 0.2).to_numpy()


def boot(G, a, b=None, nb=2000):
    days, di = np.unique(G.d.to_numpy(), return_inverse=True); x = G.adj.to_numpy(); nd = len(days)
    def sums(col):
        t, bt = parts(G, col)
        return [np.bincount(di, x * t, nd), np.bincount(di, t.astype(float), nd), np.bincount(di, x * bt, nd), np.bincount(di, bt.astype(float), nd)]
    def sp(S, I): return S[0][I].sum(-1) / S[1][I].sum(-1) - S[2][I].sum(-1) / S[3][I].sum(-1)
    Sa = sums(a); I = rng.integers(0, nd, (nb, nd)); ar = np.arange(nd)
    if b is None:
        return (float(sp(Sa, ar)), *np.percentile(sp(Sa, I), [Q, 100 - Q]))
    Sb = sums(b)
    return (float(sp(Sa, ar) - sp(Sb, ar)), *np.percentile(sp(Sa, I) - sp(Sb, I), [Q, 100 - Q]))


f = lambda t: f"{t[0]:+.2f} [{t[1]:+.2f},{t[2]:+.2f}]"
dA = boot(P, "ex_full", "ex_base"); sf = boot(P, "ex_full"); sb = boot(P, "ex_base")
print(f"\nA  Δ EX26 full − base {f(dA)} · full {f(sf)} · base {f(sb)}")
verdict = "PASS" if dA[0] > 0 and dA[1] > 0 else "NULL"
print("quintiles EX26 full:", P.groupby(np.minimum(np.ceil(P.groupby('d').ex_full.rank(pct=True) * 5), 5)).adj.mean().round(2).to_dict())
cols = ["ex_full", "ex_base", "prodphys", "prod_old"]


def spr(G, col):
    t, b = parts(G, col); return G.adj[t].mean() - G.adj[b].mean()


print("\nmonth      n       " + "  ".join(f"{x:>10s}" for x in cols) + "   (prodphys / prod_old in-sample before 04-23)")
for mo, G in P.groupby(P.d.str[:7]):
    print(f"{mo}  {len(G):6d}  " + "  ".join(f"{spr(G, x):+10.2f}" for x in cols))
for b_ in ("8-21", "21-89", "89+"):
    G = P[P.band == b_]; print(f"${b_:6s} n {len(G):6d}  Δ EX26 {spr(G, 'ex_full') - spr(G, 'ex_base'):+.2f} · full {spr(G, 'ex_full'):+.2f} · base {spr(G, 'ex_base'):+.2f}")
W = P[P.d >= "2026-04-23"]
print("W_LS 04-23..07-20 (prod OOS): phys-only", f(boot(W, "prodphys")), "· Δ vs EX26 base", f(boot(W, "prodphys", "ex_base")), "· old LS", f(boot(W, "prod_old")))
print("median daily ρ phys-only~old LS:", round(W.groupby("d").apply(lambda g: g.prodphys.rank().corr(g.prod_old.rank())).median(), 3))
print("VERDICT:", verdict)
json.dump(dict(seal=SEAL, n_train=n_ex, n_test=len(P), delta=[round(x, 3) for x in dA], full=[round(x, 3) for x in sf], base=[round(x, 3) for x in sb], verdict=verdict),
          open(f"{H}/RESULT.json", "w"), indent=1)
