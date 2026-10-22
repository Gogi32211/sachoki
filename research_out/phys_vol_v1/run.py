"""PHYS_VOL_V1 — sealed (k=2). VERIFY read once. usage: python run.py <seal16>"""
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

# ── volume layers ──
def join(f, cols):
    Z = pd.read_parquet(f"{R}/data/{f}.parquet", columns=["ticker", "date"] + cols); Z["date"] = Z.date.astype(str).str[:10]
    return Z.drop_duplicates(["ticker", "date"]).set_index(["ticker", "date"]).reindex(pd.MultiIndex.from_arrays([tk[ii], X.d.to_numpy()]))
v7 = join("vol7_signals", ["ratio", "mr", "sg", "diff", "trans", "vb2", "shift_up", "shift_dn", "prior_move", "cons"])
lb = join("lbal_signals", ["udn", "udn_c", "star", "conflict", "half_up", "half_dn", "nn", "nv_pos", "nv_neg", "nv_pos_c", "nv_neg_c", "nv_l34", "nv_l46", "nv_l3"])
lv = join("lvx_signals", ["fam", "tier", "lv_15", "lv_1h", "nv_15", "nv_1h"])
ov = join("ovdmap_signals", ["ob30", "ob60", "rc30", "rc60", "cd30", "cd60", "ho30", "ho60", "nm", "full", "hv_event", "event_k", "rv_o60", "rv_c60", "reclaim60", "handoff60"])
VOL = []
def addnum(name, arr):
    F[name] = pd.to_numeric(pd.Series(np.asarray(arr)), errors="coerce").to_numpy(float); VOL.append(name)
def addcat(name, arr):
    F[name] = pd.Categorical(pd.Series(np.asarray(arr, dtype=object)).fillna("∅").astype(str)).codes; VOL.append(name)
F["v7_ratio"] = pd.to_numeric(v7["ratio"], errors="coerce").to_numpy(float); F["v7_ratio"] = F.groupby("d").v7_ratio.rank(pct=True); VOL.append("v7_ratio")
F["v7_prior"] = pd.to_numeric(v7["prior_move"], errors="coerce").to_numpy(float); F["v7_prior"] = F.groupby("d").v7_prior.rank(pct=True); VOL.append("v7_prior")
for k_ in ("mr", "sg", "diff", "trans"): addnum("v7_" + k_, v7[k_])
for k_ in ("vb2", "shift_up", "shift_dn"): addnum("v7_" + k_, v7[k_].astype("float"))
addcat("v7_cons", v7["cons"])
for k_ in ("udn", "udn_c"): addcat("lb_" + k_, lb[k_])
for k_ in ("star", "conflict", "half_up", "half_dn", "nn"): addnum("lb_" + k_, lb[k_].astype("float"))
for k_ in ("nv_pos", "nv_neg", "nv_pos_c", "nv_neg_c", "nv_l34", "nv_l46", "nv_l3"): addnum("lb_" + k_, lb[k_])
addcat("lv_fam", lv["fam"])
for k_ in ("tier", "lv_15", "lv_1h", "nv_15", "nv_1h"): addnum("lv_" + k_, lv[k_])
for k_ in ("ob30", "ob60", "rc30", "rc60", "cd30", "cd60", "ho30", "ho60", "nm", "full", "hv_event"): addnum("ov_" + k_, ov[k_].astype("float"))
for k_ in ("event_k", "rv_o60", "rv_c60", "reclaim60", "handoff60"): addnum("ov_" + k_, ov[k_])
for lab, Z, col in (("VOL7", v7, "mr"), ("UDN★V", lb, "nv_pos"), ("L-VX", lv, "tier"), ("OVD", ov, "event_k")):
    has = Z[col].notna().to_numpy()
    print(f"coverage {lab:6s} MINE {100*has[(X.w == 'MINE').to_numpy()].mean():5.1f}% · VERIFY {100*has[(X.w == 'VERIFY').to_numpy()].mean():5.1f}%")
PV = FULL + VOL
log("volume features", len(VOL))
# ── part 1: map (descriptive) ──
print("\n===== MAP: Spearman ρ between physics raw ranks and volume measures (all eligible bars) =====")
VM = {"VOL7 ratio": F.v7_ratio, "VOL7 mr": F.v7_mr, "VOL7 sg": F.v7_sg, "UDN nv_pos−nv_neg": F.lb_nv_pos - F.lb_nv_neg,
      "L-VX tier": F.lv_tier, "L-VX lv_15": F.lv_lv_15, "OVD rv_o60": F.ov_rv_o60, "OVD rv_c60": F.ov_rv_c60}
rows_ = []
for p_ in RAW:
    rows_.append([p_] + [round(pd.Series(F[p_ + "_r"]).corr(pd.Series(m_), method="spearman"), 3) for m_ in VM.values()])
print(pd.DataFrame(rows_, columns=["phys"] + list(VM)).to_string(index=False))
dret = np.abs(c[ii] / np.r_[np.nan, c[:-1]][ii] - 1) / atrp[np.maximum(ii - 1, 0)]
absorb = (dret < 0.5) & (F.v7_mr.to_numpy() >= 4); empty = (dret > 1.0) & (F.v7_mr.to_numpy() <= 1)
eh = F.phys_e_raw_r.to_numpy() >= 0.8; mh = F.phys_m_raw_r.to_numpy() >= 0.8
print("\n===== DIVERGENCE cells (adj, MINE / VERIFY) =====")
for lab, m_ in (("ABSORPTION (small move, VOL7 mr≥4)", absorb), ("EMPTY MOVE (>1 ATR, VOL7 mr≤1)", empty),
                ("E-top & ABSORPTION", eh & absorb), ("E-top no absorption", eh & ~absorb),
                ("M-top & ABSORPTION", mh & absorb), ("M-top & EMPTY MOVE", mh & empty), ("M-top other", mh & ~absorb & ~empty)):
    line = f"{lab:38s}"
    for w_ in ("MINE", "VERIFY"):
        w = (X.w == w_).to_numpy(); mm = m_ & w
        line += f" | {w_} n {int(mm.sum()):7d} adj {X.adj.to_numpy()[mm].mean():+.2f}"
    print(line)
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
for test, pop in (("A_all", np.ones(len(X), bool)), ("B_bottoms", X.bottom.to_numpy())):
    trm = pop & (X.w == "MINE").to_numpy(); tem = pop & (X.w == "VERIFY").to_numpy()
    pf, mf = fit_pred(trm, tem, PV); pb, _ = fit_pred(trm, tem, FULL)
    G = X[tem][["d", "adj", "yr"]].reset_index(drop=True)
    Gf = spread(G, pf); Gb = spread(G, pb)
    sp = lambda G: G.adj[G.qq == 4].mean() - G.adj[G.qq == 0].mean()
    d_ = sp(Gf) - sp(Gb); lo, hi = boot_delta(Gf.dropna(subset=["qq"]), Gb.dropna(subset=["qq"]))
    yrs = {y: sp(Gf[Gf.yr == y]) - sp(Gb[Gb.yr == y]) for y in ("2024", "2025", "2026")}
    imp = pd.Series(mf.booster_.feature_importance("gain"), index=PV).sort_values(ascending=False)
    imp = (100 * imp / imp.sum()).round(1)
    print(f"\n===== {test} · VERIFY n {len(G)} =====")
    print(f"quintile ladder PHYS+VOL: {' '.join(f'{Gf.adj[Gf.qq == k].mean():+.2f}' for k in range(5))}  spread {sp(Gf):+.2f}")
    print(f"quintile ladder PHYS    : {' '.join(f'{Gb.adj[Gb.qq == k].mean():+.2f}' for k in range(5))}  spread {sp(Gb):+.2f}")
    print(f"Δ (full − base) {d_:+.2f} [{lo:+.2f},{hi:+.2f}] · years {' '.join(f'{y[2:]}:{x:+.2f}' for y, x in yrs.items())}")
    print("gain share % (full):", imp.head(14).to_dict())
    res[test] = (d_, lo, hi, yrs)
print("\n===== VERDICT (k=2) =====")
for t_, (d_, lo, hi, yrs) in res.items():
    yv = sum(x > 0 for x in yrs.values())
    ok_ = d_ >= 1.0 and lo > 0 and yv >= 2
    print(f"{t_}: Δ {d_:+.2f} [{lo:+.2f},{hi:+.2f}] · years>0 {yv}/3 → {'PASS' if ok_ else 'NULL'}")
log("done")
