"""BOTTOM_EVIDENCE_V1 — sealed spec; VERIFY read once."""
import os, sys, json, hashlib, time, warnings
import numpy as np, pandas as pd, duckdb, pyarrow.parquet as pq
warnings.filterwarnings("ignore")
H = os.path.dirname(os.path.abspath(__file__)); S = os.path.dirname(H); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{R}/backend")
from studio.paths import db_path
from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
END = "2026-09-10"; cache = f"{H}/frame.parquet"
if not os.path.exists(cache):
    a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    tk = [r[0] for r in a.execute("SELECT DISTINCT ticker FROM bars WHERE universe IN ('sp500','nasdaq')").fetchall()]
    B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v, atr_14 atr, rsi_14 rsi,
        coalesce(CAST(w2_sc AS INT),0)+coalesce(CAST(w2_spring AS INT),0)+coalesce(CAST(wyc_spring AS INT),0)+coalesce(CAST(wt_spring AS INT),0) wy
        FROM bars WHERE universe<>'index' AND ticker IN (SELECT DISTINCT ticker FROM bars WHERE universe IN ('sp500','nasdaq'))
        QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
    SPY = a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close spy FROM bars WHERE universe='index' AND ticker='SPY'").fetchdf()
    a.close()
    B = B.merge(SPY, on="d", how="left").sort_values(["ticker", "d"]).reset_index(drop=True); log("db", len(B))
    g = B.groupby("ticker", sort=False); tkv = B.ticker.to_numpy(); n = len(B)
    h = B.h.to_numpy(float); l = B.l.to_numpy(float); c = B.c.to_numpy(float); atr = B.atr.to_numpy(float); v = B.v.to_numpy(float)
    def sh(x, k, fill):
        y = np.full(n, fill, dtype=float)
        if k > 0: ok = np.r_[tkv[k:] == tkv[:-k], [False] * k]; y[:-k] = np.where(ok[:-k], x[k:], fill)
        else: k2 = -k; ok = np.r_[[False] * k2, tkv[k2:] == tkv[:-k2]]; y[k2:] = np.where(ok[k2:], x[:-k2], fill)
        return y
    fmin5 = np.full(n, np.inf); fmax20 = np.full(n, -np.inf); valid = np.ones(n, bool)
    for k in range(1, 21):
        lk = sh(l, k, np.nan); ck = sh(c, k, np.nan); valid &= np.isfinite(ck)
        if k <= 5: fmin5 = np.minimum(fmin5, lk)
        fmax20 = np.maximum(fmax20, ck)
    y = ((fmin5 > l) & (fmax20 >= c + 2 * atr)).astype(float); y[~valid | ~np.isfinite(atr) | (atr <= 0)] = np.nan
    roll = lambda col, w, f: g[col].transform(lambda s: getattr(s.shift(1).rolling(w, min_periods=w), f)()).to_numpy()
    prev10 = roll("l", 10, "min"); lo60 = roll("l", 60, "min"); hi25 = roll("h", 25, "max"); lo25 = roll("l", 25, "min"); v20 = roll("v", 20, "mean")
    newlow = l < prev10
    near = (np.abs(l - lo60) <= atr)
    # tests of the 60-bar floor: bars in t-60..t-1 with low within 0.5 atr of lo60
    L = pd.DataFrame({"l": l, "lo": lo60, "atr": atr, "tk": tkv})
    tests = np.zeros(n)
    for k in range(1, 61):
        lk = sh(l, -k, np.nan); tests += (np.abs(lk - lo60) <= 0.5 * atr)
    retest = near & (tests >= 2) & ~newlow
    hi20 = g.c.transform(lambda s: s.rolling(20, min_periods=20).max()).to_numpy(); lo20 = g.l.transform(lambda s: s.rolling(20, min_periods=20).min()).to_numpy()
    pos20 = (c - lo20) / (hi20 - lo20)
    ema200 = g.c.transform(lambda s: s.ewm(span=200, adjust=False).mean()).to_numpy()
    ratio = c / B.spy.to_numpy(float); B["ratio"] = ratio; ema200r = g.ratio.transform(lambda s: s.ewm(span=200, adjust=False).mean()).to_numpy()
    quality = (c > ema200) & (ratio > ema200r)
    volclimax = v >= 2 * v20
    structure = (B.wy.to_numpy() > 0) | ((hi25 - lo25) / lo25 <= 0.35)
    F = pd.DataFrame({"ticker": tkv, "d": B.d.to_numpy(), "c": c, "l": l, "atr": atr, "rsi": B.rsi.to_numpy(float), "y": y, "pos20": pos20,
                      "newlow": newlow, "retest": retest, "quality": quality, "volclimax": volclimax, "structure": structure})
    # stores
    O = pd.read_parquet(f"{R}/data/opportunities_pprtv_fixed_2026-10-11.parquet", columns=["ticker", "sig_date"]).drop_duplicates()
    O["edge"] = 1; O = O.rename(columns={"sig_date": "d"}); F = F.merge(O, on=["ticker", "d"], how="left"); F["edge"] = F.edge.fillna(0).astype(bool)
    CS = pd.read_parquet(f"{S}/conf_oos/scored_tk.parquet", columns=["ticker", "d", "hav", "conf_mine", "xbook"]); CS["d"] = CS.d.astype(str).str[:10]
    F = F.merge(CS[CS.hav][["ticker", "d", "conf_mine", "xbook"]], on=["ticker", "d"], how="left"); log("conf joined", int(F.conf_mine.notna().sum()))
    AN = pd.read_parquet(f"{R}/data/anatomy_signals.parquet", columns=["ticker", "date", "v", "rs"]); AN["d"] = AN.date.astype(str).str[:10]
    AN["anat"] = (AN.v == "rev") & AN.rs.fillna(False).astype(bool); F = F.merge(AN[["ticker", "d", "anat"]], on=["ticker", "d"], how="left"); F["anat"] = F.anat.fillna(False).astype(bool)
    MR = pd.read_parquet(f"{R}/data/mtf_rev_signals.parquet"); MR["d"] = MR.date.astype(str).str[:10]
    MR["echo"] = MR.rev_4h.fillna(False).astype(bool) & MR.rev_1h.fillna(False).astype(bool) & MR.mature_4h & MR.mature_1h
    F = F.merge(MR[["ticker", "d", "echo"]], on=["ticker", "d"], how="left"); F["echo"] = F.echo.fillna(False).astype(bool)
    TP = pd.read_parquet(f"{R}/data/turn_pct.parquet", columns=["ticker", "date", "turn_plus"]); TP["d"] = TP.date.astype(str).str[:10]
    F = F.merge(TP[["ticker", "d", "turn_plus"]], on=["ticker", "d"], how="left")
    F = F.sort_values(["ticker", "d"]).reset_index(drop=True); gg = F.groupby("ticker", sort=False)
    tp = F.turn_plus.to_numpy(float); tpp = gg.turn_plus.shift(1).to_numpy(float)
    F["turnp"] = (tp >= 50) | ((tp - tpp) >= 25)
    for col in ("edge", "anat", "echo", "volclimax", "structure"):
        s = F[col].astype(int); F[col + "3"] = ((s + gg[col].shift(1).fillna(0).astype(int) + gg[col].shift(2).fillna(0).astype(int)) > 0)
    F["conf3"] = gg.conf_mine.transform(lambda s: s.rolling(3, min_periods=1).max())
    F = F[(F.c >= 21) & (F.d >= "2021-10-01") & (F.d <= END) & F.y.notna() & (F.newlow | F.retest)].reset_index(drop=True)
    F.to_parquet(cache, index=False); log("frame", F.shape, "newlow", int(F.newlow.sum()), "retest", int(F.retest.sum()))
F = pd.read_parquet(cache)
d = F.d.to_numpy(); yr = np.array([x[:4] for x in d]); MINE = d <= "2023-12-31"; VER = ~MINE
conf_cut = np.nanquantile(F.conf3[MINE], 0.8); F["confhi"] = F.conf3 >= conf_cut
AX = ["edge3", "confhi", "anat3", "echo3", "turnp", "volclimax3", "structure3", "quality"]
F["N"] = F[AX].astype(int).sum(1)
F["clv"] = (F.c - F.l) / F.atr; F["atrp"] = F.atr / F.c
pq_ = np.quantile(F.pos20[MINE].dropna(), [.2, .4, .6, .8]); cq = np.quantile(F.clv[MINE], [.25, .5, .75]); aq = np.quantile(F.atrp[MINE], [1/3, 2/3])
anchor = F.retest.astype(int).to_numpy()
st_c = np.digitize(F.pos20.fillna(0), pq_) * 10000 + anchor * 5000 + np.digitize(F.clv, cq) * 100 + np.digitize(F.atrp, aq) * 10 + (yr.astype(int) - 2021)
st_n = np.digitize(F.pos20.fillna(0), pq_) * 10000 + anchor * 5000 + np.digitize(F.atrp, aq) * 10 + (yr.astype(int) - 2021)
y = F.y.to_numpy(); N = F.N.to_numpy(); xb = F.xbook.to_numpy(); days, dix = np.unique(d, return_inverse=True)
print("conf cut", round(conf_cut, 3), "| axis prevalence VERIFY %:", {a_: round(F.loc[VER, a_].mean() * 100, 1) for a_ in AX})
print("N distribution VERIFY:", F.loc[VER, "N"].value_counts().sort_index().to_dict())
log("rows", len(F), "MINE", int(MINE.sum()), "VER", int(VER.sum()), "base y MINE %.3f VER %.3f" % (y[MINE].mean(), y[VER].mean()))
Q = 0.05 / 2 / 2 * 100; rng = np.random.default_rng(1018)
from scipy.stats import spearmanr
def base_of(st, win):
    e = pd.Series(y[win]).groupby(st[win]).mean(); return pd.Series(st).map(e).to_numpy()
def lift(mask, e):
    s = mask & np.isfinite(e); return y[s].sum() / max(e[s].sum(), 1e-9)
def ratio_ci(mA, mB, e):
    sA = mA & np.isfinite(e); sB = mB & np.isfinite(e)
    yA = np.bincount(dix[sA], weights=y[sA], minlength=len(days)); eA = np.bincount(dix[sA], weights=e[sA], minlength=len(days))
    yB = np.bincount(dix[sB], weights=y[sB], minlength=len(days)); eB = np.bincount(dix[sB], weights=e[sB], minlength=len(days))
    I = rng.integers(0, len(days), (1000, len(days)))
    bs = (yA[I].sum(1) / np.maximum(eA[I].sum(1), 1e-9)) / np.maximum(yB[I].sum(1) / np.maximum(eB[I].sum(1), 1e-9), 1e-9)
    return np.percentile(bs, [Q, 100 - Q])
res = {}
for name, st in (("WITH_candle", st_c), ("NO_candle", st_n)):
    e = base_of(st, VER); rungs = {}
    for r in range(0, 6):
        m = (N == r) if r < 5 else (N >= 5); mv = m & VER
        if mv.sum() >= 200:
            rungs[r] = {"n": int(mv.sum()), "raw": float(y[mv].mean()), "lift": float(lift(mv, e))}
            if np.isfinite(xb[mv]).sum() > 100: rungs[r]["xbook"] = float(np.nanmean(xb[mv]) * 100)
    ks = sorted(rungs); rho = spearmanr(ks, [rungs[k]["lift"] for k in ks])[0] if len(ks) >= 3 else np.nan
    hi_, lo_ = (N >= 4) & VER, (N <= 1) & VER
    Rv = lift(hi_, e) / lift(lo_, e); ci = ratio_ci(hi_, lo_, e)
    yrs = {}
    for yy in ("2022", "2023", "2024", "2025", "2026"):
        w = yr == yy; ey = base_of(st, w); yrs[yy] = float(lift((N >= 4) & w, ey) / lift((N <= 1) & w, ey)) if ((N >= 4) & w).sum() >= 50 else np.nan
    PASS = bool(rho >= 0.8 and ci[0] > 1 and sum(v > 1 for v in yrs.values() if np.isfinite(v)) >= 4)
    res[name] = {"rungs": rungs, "spearman": float(rho), "R_ge4_vs_le1": float(Rv), "R_ci": [float(ci[0]), float(ci[1])], "years": yrs, "PASS": PASS}
    print(f"=== LADDER {name}: rho {rho:+.2f} | R(≥4/≤1) {Rv:.3f} CI [{ci[0]:.3f}, {ci[1]:.3f}] | years {dict((k, round(v, 2)) for k, v in yrs.items())} | PASS {PASS}")
    for k in ks: print("   N=%s%s n=%6d raw %.3f lift %.3f xbook %s" % (k, "+" if k == 5 else " ", rungs[k]["n"], rungs[k]["raw"], rungs[k]["lift"], round(rungs[k].get("xbook", np.nan), 2)))
# per-axis increment (descriptive): lift of axis present vs absent, WITH candle strata
e = base_of(st_c, VER)
print("--- per-axis lift (VERIFY, with-candle strata, present vs absent):")
for a_ in AX:
    m = F[a_].to_numpy(); print("   %-12s present %.3f (n=%d) | absent %.3f" % (a_, lift(m & VER, e), int((m & VER).sum()), lift(~m & VER, e)))
# ---- model
import lightgbm as lgb
from sklearn.metrics import roc_auc_score
T = pq.read_table(f"{S}/turn_sig/frame.parquet").to_pandas()
sig_cols = [c_ for c_ in T.columns if c_ not in ("ticker", "d", "c", "pp", "pos20", "xbook")]
T = T[["ticker", "d"] + sig_cols]; T[sig_cols] = T[sig_cols].fillna(0).astype(np.int8)
M = F[["ticker", "d"]].merge(T, on=["ticker", "d"], how="left"); M[sig_cols] = M[sig_cols].fillna(0).astype(np.int8)
base_cols = ["pos20", "clv", "atrp", "rsi"]; Xb = F[base_cols].copy(); Xb["newlow"] = F.newlow.astype(int); Xb["retest"] = F.retest.astype(int)
Xa = F[AX].astype(int); Xa.columns = ["AX_" + a_ for a_ in AX]
Xfull = pd.concat([Xb, Xa, M[sig_cols].reset_index(drop=True)], axis=1); Xaxes = pd.concat([Xb, Xa], axis=1)
P = dict(objective="binary", num_leaves=31, learning_rate=0.05, feature_fraction=0.5, min_data_in_leaf=500, verbose=-1, seed=1018, bagging_fraction=0.8, bagging_freq=1)
def fit_pred(X):
    mdl = lgb.train(P, lgb.Dataset(X[MINE], y[MINE]), num_boost_round=400); return mdl, mdl.predict(X[VER])
mb, pb = fit_pred(Xb); mx, px = fit_pred(Xaxes); mf, pf = fit_pred(Xfull)
yv = y[VER]; dv = dix[VER]
auc_b, auc_x, auc_f = roc_auc_score(yv, pb), roc_auc_score(yv, px), roc_auc_score(yv, pf)
ud = np.unique(dv); I = rng.integers(0, len(ud), (300, len(ud))); diffs = []
for i in I:
    cnt = np.bincount(i, minlength=len(ud)); w = cnt[np.searchsorted(ud, dv)]
    diffs.append(roc_auc_score(yv, pf, sample_weight=w) - roc_auc_score(yv, pb, sample_weight=w))
lo_d, hi_d = np.percentile(diffs, [Q, 100 - Q])
PASS_B = bool((auc_f - auc_b) >= 0.02 and lo_d > 0)
print(f"=== MODEL: AUC baseline {auc_b:.4f} | axes-only {auc_x:.4f} | full {auc_f:.4f} | diff full-base {auc_f-auc_b:+.4f} CI [{lo_d:+.4f}, {hi_d:+.4f}] | PASS {PASS_B}")
imp = pd.Series(mf.feature_importance("gain"), index=Xfull.columns).sort_values(ascending=False); print("--- gain top 25:"); print((imp.head(25) / imp.sum() * 100).round(2).to_string())
# calibration deciles of full model on VERIFY
dec = pd.qcut(pd.Series(pf).rank(method="first"), 10, labels=False); cal = pd.DataFrame({"dec": dec, "y": yv}).groupby("dec").y.mean()
print("--- full-model VERIFY decile bottom rate:", cal.round(3).tolist())
res["MODEL"] = {"auc_base": auc_b, "auc_axes": auc_x, "auc_full": auc_f, "diff": auc_f - auc_b, "ci": [lo_d, hi_d], "PASS": PASS_B, "top_gain": (imp.head(25) / imp.sum() * 100).round(2).to_dict(), "deciles": cal.round(4).tolist()}
json.dump(res, open(f"{H}/result.json", "w"), indent=1, default=float)
