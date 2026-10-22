"""PHYS_WHOLE_V1 — sealed (k=2). VERIFY read once. usage: python run.py <seal16>"""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend"); from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
S_ = 0.0015; MINE = ("2021-10-01", "2023-12-31"); VER = ("2024-01-01", "2026-07-20")
K = 2; Q = 0.05 / K / 2 * 100; rng = np.random.default_rng(7)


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


RAW = ["phys_r_raw", "phys_c_raw", "phys_h_raw", "phys_m_raw", "phys_e_raw", "phys_k_x", "phys_s_net"]
CAT = ["phys_r", "phys_regime", "phys_m", "phys_e", "phys_k", "phys_c", "phys_h", "phys_s", "phys_gap_true", "phys_wyc"]
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av, rsi_14,
    {', '.join(RAW)}, phys_e_release, {', '.join(f"coalesce({x},'') {x}" for x in CAT)}
    FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
ends_of = np.repeat(ends, ends - starts); D = B.d.to_numpy()
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
ok = (D >= MINE[0]) & (D <= VER[1]) & (c >= 8) & (c * B.av.to_numpy(float) >= 3e6) & np.isfinite(atrp) & (np.arange(n) + 2 < ends_of)
band = np.where(c >= 89, 2, np.where(c >= 21, 1, 0)); win = np.where(D <= MINE[1], "MINE", "VERIFY")
log("bars", n, "eligible", int(ok.sum()))
# ── ▽△ 💪🏆 bottoms (HL_RS_V1 definition) ──
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D]))
A = pd.read_parquet(f"{R}/data/anatomy_signals.parquet", columns=["ticker", "date", "v", "rs"]); A["date"] = A.date.astype(str).str[:10]
A["bi"] = pos.reindex(pd.MultiIndex.from_arrays([A.ticker.to_numpy(), A.date.to_numpy()])).to_numpy(); A = A[A.bi.notna()]
ai = A.bi.astype(np.int64).to_numpy()
v = np.full(n, "", dtype=object); v[ai] = A.v.fillna("").to_numpy(); rs = np.zeros(n, bool); rs[ai] = A.rs.astype("boolean").fillna(False).to_numpy(dtype=bool)
px = pd.read_parquet(f"{R}/data/etf_px.parquet"); px.index = px.index.astype(str).str[:10]
sm = json.load(open(f"{R}/data/sector_map.json"))
S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB", "Consumer Discretionary": "XLY",
       "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU", "Communication Services": "XLC", "Real Estate": "XLRE"}
sec = np.zeros(n, bool)
for s, e in zip(starts, ends):
    et = S2E.get(sm.get(tk[s], ""), "SPY"); ds = pd.Index(D[s:e])
    with np.errstate(invalid="ignore", divide="ignore"):
        r = c[s:e] / px[et].reindex(ds).to_numpy(float)
    ee = pd.Series(r).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy(); sec[s:e] = (r > ee) & ~np.isnan(ee)
bottom = np.isin(v, ["rev", "shake"]) & rs & sec
# ── labels ──
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[ok[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
C = pd.DataFrame({"w": win[ctrl], "d": D[ctrl], "b": band[ctrl], "q": aq(ctrl),
                  "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
cm = C.groupby(["w", "d", "b", "q"]).r.mean()
idx = np.flatnonzero(ok)
ret = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in idx]) * 100
X = pd.DataFrame({"i": idx, "d": D[idx], "w": win[idx], "bottom": bottom[idx], "ret": ret})
X["adj"] = X.ret - cm.reindex(pd.MultiIndex.from_arrays([X.w, X.d, band[idx], aq(idx)])).to_numpy()
X = X[np.isfinite(X.adj)].reset_index(drop=True); X["y"] = X.adj.clip(-30, 100); X["yr"] = X.d.str[:4]
ii = X.i.to_numpy()
log("labelled", len(X), "· bottoms", int(X.bottom.sum()))
# ── features: per-date cross-sectional pct ranks for raw values ──
F = pd.DataFrame({"d": X.d.to_numpy()})
F["atr_r"] = atrp[ii]; F["logc"] = np.log(c[ii]); F["rsi"] = B.rsi_14.to_numpy(float)[ii]
for x in RAW: F[x] = B[x].to_numpy(float)[ii]
F["atr_r"] = F.groupby("d").atr_r.rank(pct=True)
for x in RAW: F[x + "_r"] = F.groupby("d")[x].rank(pct=True)
F["phys_e_release"] = pd.to_numeric(B.phys_e_release, errors="coerce").to_numpy(float)[ii]
for x in CAT: F[x] = pd.Categorical(B[x].to_numpy()[ii]).codes
BASE = ["atr_r", "logc", "rsi"]; PHYS = [x + "_r" for x in RAW] + ["phys_e_release"] + CAT; FULL = BASE + PHYS
log("features built")
import lightgbm as lgb


def fit_pred(mask_train, mask_test, cols):
    tr = np.flatnonzero(mask_train); tr = tr[np.random.default_rng(7).random(len(tr)) < 0.5]
    m = lgb.LGBMRegressor(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=2000, subsample=0.8, subsample_freq=1,
                          colsample_bytree=0.8, random_state=7, verbose=-1)
    m.fit(F.iloc[tr][cols], X.y.iloc[tr])
    return m.predict(F[mask_test][cols]), m


def spread(G, pred):
    G = G.assign(p=pred); G["qq"] = G.groupby("d").p.transform(lambda s: pd.qcut(s.rank(method="first"), 5, labels=False) if len(s) >= 5 else np.nan)
    return G


def boot_delta(Gf, Gb, nb=1000):
    days = np.unique(Gf.d.to_numpy()); di = {d: k for k, d in enumerate(days)}
    def per_day(G):
        ix = np.array([di[d] for d in G.d.to_numpy()]); x = G.adj.to_numpy(); top = (G.qq == 4).to_numpy(); bot = (G.qq == 0).to_numpy()
        return (np.bincount(ix, x * top, len(days)), np.bincount(ix, top.astype(float), len(days)),
                np.bincount(ix, x * bot, len(days)), np.bincount(ix, bot.astype(float), len(days)))
    a1, a2, a3, a4 = per_day(Gf); b1, b2, b3, b4 = per_day(Gb)
    I = rng.integers(0, len(days), (nb, len(days)))
    sf = a1[I].sum(1) / a2[I].sum(1) - a3[I].sum(1) / a4[I].sum(1); sb = b1[I].sum(1) / b2[I].sum(1) - b3[I].sum(1) / b4[I].sum(1)
    return np.percentile(sf - sb, [Q, 100 - Q])


res = {}
for test, pop in (("T1_all", np.ones(len(X), bool)), ("T2_bottoms", X.bottom.to_numpy())):
    trm = pop & (X.w == "MINE").to_numpy(); tem = pop & (X.w == "VERIFY").to_numpy()
    pf, mf = fit_pred(trm, tem, FULL); pb, _ = fit_pred(trm, tem, BASE)
    G = X[tem][["d", "adj", "yr"]].reset_index(drop=True)
    Gf = spread(G, pf); Gb = spread(G, pb)
    sp = lambda G: G.adj[G.qq == 4].mean() - G.adj[G.qq == 0].mean()
    d_ = sp(Gf) - sp(Gb); lo, hi = boot_delta(Gf.dropna(subset=["qq"]), Gb.dropna(subset=["qq"]))
    yrs = {y: sp(Gf[Gf.yr == y]) - sp(Gb[Gb.yr == y]) for y in ("2024", "2025", "2026")}
    imp = pd.Series(mf.booster_.feature_importance("gain"), index=FULL).sort_values(ascending=False)
    imp = (100 * imp / imp.sum()).round(1)
    print(f"\n===== {test} · VERIFY n {len(G)} =====")
    print(f"quintile ladder FULL : {' '.join(f'{Gf.adj[Gf.qq == k].mean():+.2f}' for k in range(5))}  spread {sp(Gf):+.2f}")
    print(f"quintile ladder BASE : {' '.join(f'{Gb.adj[Gb.qq == k].mean():+.2f}' for k in range(5))}  spread {sp(Gb):+.2f}")
    print(f"Δ (full − base) {d_:+.2f} [{lo:+.2f},{hi:+.2f}] · years {' '.join(f'{y[2:]}:{x:+.2f}' for y, x in yrs.items())}")
    print("gain share % (full):", imp.head(10).to_dict())
    res[test] = (d_, lo, hi, yrs)
print("\n===== descriptive: raw-value quintile ladders (adj, all eligible bars) =====")
for x in RAW:
    line = f"{x:12s}"
    for w_ in ("MINE", "VERIFY"):
        m = (X.w == w_).to_numpy(); r_ = F[x + "_r"].to_numpy()[m]; y_ = X.adj.to_numpy()[m]
        qb = np.minimum((r_ * 5).astype(int), 4); ok_ = np.isfinite(r_)
        line += f" | {w_} " + " ".join(f"{y_[ok_ & (qb == k)].mean():+.2f}" for k in range(5))
    print(line)
print("\n===== VERDICT (k=2) =====")
for t_, (d_, lo, hi, yrs) in res.items():
    yv = sum(x > 0 for x in yrs.values())
    ok_ = d_ >= 1.0 and lo > 0 and yv >= 2
    print(f"{t_}: Δ {d_:+.2f} [{lo:+.2f},{hi:+.2f}] · years>0 {yv}/3 → {'PASS' if ok_ else 'NULL'}")
log("done")
