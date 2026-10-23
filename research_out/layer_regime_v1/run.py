"""LAYER_REGIME_V1 — layer divergence persistence + regime switch (k=2). See spec.json."""
import os, sys, json, time, hashlib, warnings; warnings.filterwarnings("ignore")
import numpy as np, pandas as pd, lightgbm as lgb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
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





# 10-bar matured return for the regime read
@njit(cache=True)
def r10(o, c, b, jend):
    if b + 10 >= jend: return np.nan
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan
    return c[b + 10] * (1 - S_) / e - 1
C10 = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": np.array([r10(o, c, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
cm10 = C10.groupby(["d", "b", "q"]).r.mean()
lay = lambda x: "ATR" if x in ("atr_r", "logc", "rsi") else "PHYS" if x.startswith("phys") else "VOL7" if x.startswith("v7_") else "UDN" if x.startswith("lb_") else "LVX" if x.startswith("lv_") else "OVD" if x.startswith("ov_") else "TZL"
GROUPS = {g: [x for x in feats if lay(x) == g] for g in ["ATR", "PHYS", "VOL7", "UDN", "LVX", "OVD", "TZL"]}; GROUPS["ALL"] = feats
m = fin & (D[rows] >= "2021-10-01") & (D[hz][rows] <= "2023-12-31")
tr = np.flatnonzero(m); tr = tr[np.random.default_rng(7).random(len(tr)) < 0.5]
T = np.flatnonzero(fin & ok[rows] & (D[rows] >= "2024-01-01") & (D[rows] <= "2026-07-20")); ti = rows[T]
a10 = np.array([r10(o, c, int(i), int(ends_of[i])) for i in ti]) * 100 - cm10.reindex(pd.MultiIndex.from_arrays([D[ti], band[ti], aq(ti)])).to_numpy()
P = pd.DataFrame({"d": D[ti], "adj": adj[T], "a10": a10})
for g, fs in GROUPS.items():
    P[g] = lgb.LGBMRegressor(**L.PARAMS).fit(X.iloc[tr][fs], y[tr]).predict(X.iloc[T][fs])
log(f"OOS bars {len(P)} · dates {P.d.nunique()} · trained on {len(tr)}")
days = np.sort(P.d.unique()); di = np.searchsorted(days, P.d.to_numpy()); nd = len(days)
SB, S10 = {}, {}   # daily spreads
for g in GROUPS:
    r = P.groupby("d")[g].rank(pct=True).to_numpy(); t_ = r > 0.8; b_ = r <= 0.2
    for out, col in ((SB, "adj"), (S10, "a10")):
        x = P[col].to_numpy(); v = np.isfinite(x); x = np.where(v, x, 0)
        out[g] = np.bincount(di, x * t_, nd) / np.bincount(di, t_ & v, nd) - np.bincount(di, x * b_, nd) / np.bincount(di, b_ & v, nd)
SB = pd.DataFrame(SB, index=days); S10 = pd.DataFrame(S10, index=days)
# monthly spreads pooled ≈ mean of daily spreads (equal-ish daily counts)
M = SB.groupby(SB.index.str[:7]).mean()
print("\n=== A. monthly book spread per model (pp), OOS 2024-01..2026-07 ===")
print(M.round(2).to_string())
print("\nmean 31 months:", M.mean().round(2).to_dict()); print("months > 0:", (M > 0).sum().to_dict())
print("\ncorrelation of monthly spreads (31 months):"); print(M.drop(columns="ALL").corr().round(2).to_string())
for yr in ("2024", "2025", "2026"):
    Mi = M[M.index.str[:4] == yr]
    print(f"{yr} ({len(Mi)} m): PHYS~ATR {Mi.PHYS.corr(Mi.ATR):+.2f} · ATR~VOL7 {Mi.ATR.corr(Mi.VOL7):+.2f} · UDN~OVD {Mi.UDN.corr(Mi.OVD):+.2f} · TZL~LVX {Mi.TZL.corr(Mi.LVX):+.2f} · PHYS~TZL {Mi.PHYS.corr(Mi.TZL):+.2f}")
print("lag-1 autocorrelation of monthly spreads:", {g: round(M[g].autocorr(1), 2) for g in M.columns}, "· PHYS−ATR:", round((M.PHYS - M.ATR).autocorr(1), 2))
# B. regime read (matured) and tests
R = S10.rolling(20).mean().shift(10)          # sessions i-29 .. i-10
ok_i = R.notna().all(1)
x1 = np.sign(R.PHYS - R.ATR); y1 = SB.PHYS - SB.ATR
b1 = (x1 * y1)[ok_i]
choice = R[["PHYS", "ATR", "ALL"]].idxmax(1)
sw = pd.Series([SB.at[d, g] if isinstance(g, str) else np.nan for d, g in zip(SB.index, choice)], index=SB.index)
b2 = (sw - SB.ALL)[ok_i]
rng2 = np.random.default_rng(20261023); QQ = 0.05 / 2 / 2 * 100
def block_ci(s, blk=20, nb=2000):
    v = s.to_numpy(); n_ = len(v); k_ = int(np.ceil(n_ / blk))
    st = rng2.integers(0, n_ - blk + 1, (nb, k_)); idx = (st[:, :, None] + np.arange(blk)).reshape(nb, -1)[:, :n_]
    return float(v.mean()), *np.percentile(v[idx].mean(1), [QQ, 100 - QQ])
res = {}
for name, s in (("B1", b1), ("B2", b2)):
    mu, lo, hi = block_ci(s); yrs = s.groupby(s.index.str[:4]).mean()
    res[name] = dict(mean=round(mu, 3), ci=[round(lo, 3), round(hi, 3)], years={k_: round(v_, 2) for k_, v_ in yrs.items()},
                     verdict="PASS" if (mu > 0 and lo > 0 and (yrs > 0).sum() >= 2) else "NULL")
    print(f"\n{name}: mean {mu:+.3f} pp/day [{lo:+.3f},{hi:+.3f}] · years {res[name]['years']} · n days {len(s)} → {res[name]['verdict']}")
print("B1 detail: regime says PHYS on", f"{(x1[ok_i] > 0).mean():.0%}", "of days · PHYS−ATR spread when PHYS-regime", f"{y1[ok_i & (x1 > 0)].mean():+.2f}", "· when ATR-regime", f"{y1[ok_i & (x1 < 0)].mean():+.2f}")
print("B2 detail: choice share", choice[ok_i].value_counts(normalize=True).round(2).to_dict(), "· switch mean", f"{sw[ok_i].mean():+.2f}", "· static ALL", f"{SB.ALL[ok_i].mean():+.2f}", "· static PHYS", f"{SB.PHYS[ok_i].mean():+.2f}", "· static ATR", f"{SB.ATR[ok_i].mean():+.2f}")
json.dump(dict(oos_days=int(nd), results=res, monthly=M.round(3).to_dict()), open(f"{H}/RESULT.json", "w"), indent=1)
