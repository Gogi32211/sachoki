"""BOTTOM_FINGERPRINT_V1 — spec sealed; stage 'frame' builds the cache, 'run' computes MINE+VERIFY (VERIFY read once)."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd, duckdb, pyarrow.parquet as pq, pyarrow.compute as pc
H = os.path.dirname(os.path.abspath(__file__)); S = os.path.dirname(H); R = "/Users/sachoki/Desktop/sachoki-desktop"
SEAL = hashlib.sha256(open(f"{H}/spec_amend1.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
STAGE = sys.argv[2]
sys.path.insert(0, f"{R}/backend")
from studio.paths import db_path
from studio.db import UNIVERSE_PRIORITY_SQL as U
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
cache = f"{H}/frame_a1.parquet"
if STAGE == "frame":
    a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    tk = [r[0] for r in a.execute("SELECT DISTINCT ticker FROM bars WHERE universe='sp500'").fetchall()]
    D = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, low l, close c, atr_14 atr, coalesce(bar_line5,'') l5
        FROM bars WHERE ticker IN (SELECT DISTINCT ticker FROM bars WHERE universe='sp500') AND universe<>'index'
        QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
    Kf = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d FROM bars WHERE close>=5 AND universe<>'index'
      QUALIFY row_number() OVER (PARTITION BY ticker,date ORDER BY {U})=1 ORDER BY ticker,date""").fetchdf()
    a.close(); log("db rows", len(D), "tickers", D.ticker.nunique())
    g = D.groupby("ticker", sort=False)
    prev10 = g.l.transform(lambda s: s.shift(1).rolling(10, min_periods=10).min())
    D["cand"] = D.l < prev10
    fmin5 = g.l.transform(lambda s: s[::-1].rolling(5, min_periods=5).min()[::-1].shift(-1))
    fmax20 = g.c.transform(lambda s: s[::-1].rolling(20, min_periods=20).max()[::-1].shift(-1))
    D["y"] = ((fmin5 > D.l) & (fmax20 >= D.l + 2 * D.atr)).astype(float)
    D.loc[fmin5.isna() | fmax20.isna() | D.atr.isna(), "y"] = np.nan
    hi20 = g.c.transform(lambda s: s.rolling(20, min_periods=20).max()); lo20 = g.l.transform(lambda s: s.rolling(20, min_periods=20).min())
    D["fmax20"] = fmax20; D["pos20"] = (D.c - lo20) / (hi20 - lo20); D["atrp"] = D.atr / D.c
    D["r2x"] = D.l5.str.contains("R2X").astype(np.int8)
    D = D[D.cand & (D.c >= 21) & (D.d >= "2021-10-01")].drop(columns=["cand", "l5"]).reset_index(drop=True)
    log("candidates", len(D), "censored", int(D.y.isna().sum()))
    T = pq.read_table(f"{S}/turn_sig/frame.parquet", filters=[("ticker", "in", tk)]).to_pandas()
    T = T.drop(columns=["c", "pp", "pos20", "xbook"]) if "xbook" in T.columns else T
    D = D.merge(T, on=["ticker", "d"], how="left"); log("signals joined", D.shape)
    CS = pd.read_parquet(f"{S}/conf_oos/scored.parquet", columns=["d", "hav", "xbook", "conf_mine"])
    ix = CS.index.to_numpy(); assert (Kf.d.to_numpy()[ix] == CS.d.astype(str).str[:10].to_numpy()).mean() > 0.999
    CS["ticker"] = Kf.ticker.to_numpy()[ix]; CS["d"] = CS.d.astype(str).str[:10]
    D = D.merge(CS[CS.hav][["ticker", "d", "xbook", "conf_mine"]], on=["ticker", "d"], how="left")
    TP = pd.read_parquet(f"{R}/data/turn_pct.parquet", columns=["ticker", "date", "turn_plus"]); TP["d"] = TP.date.astype(str).str[:10]
    D = D.merge(TP[["ticker", "d", "turn_plus"]], on=["ticker", "d"], how="left")
    MR = pd.read_parquet(f"{R}/data/mtf_rev_signals.parquet"); MR["d"] = MR.date.astype(str).str[:10]
    MR["echo"] = (MR.rev_4h.fillna(False).astype(bool) & MR.rev_1h.fillna(False).astype(bool) & MR.mature_4h & MR.mature_1h).astype(np.int8)
    D = D.merge(MR[["ticker", "d", "echo"]], on=["ticker", "d"], how="left")
    D.to_parquet(cache, index=False); log("frame cached", D.shape); sys.exit()

D = pd.read_parquet(cache)
sigcols = [c for c in D.columns if c.startswith(("sig_", "T=", "Z=", "L=", "VOL=", "U=", "DN=", "EDGE=")) or c in
           ("bo_up","bx_up","be_up","vbo_up","fbo_bull","fbo_bear","load","bf_buy","bf_sell","rocket","hilo_buy","best_long","tz_bull",
            "w2_sc","w2_ar","w2_st","w2_spring","w2_sos","w2_jac","w2_lps","w2_evr","w2_accum","w2_break","wt_sos","wt_spring","wt_lps","wt_evr",
            "ad_fresh","ad_cluster","prebreak_prime","prebreak_ready","prebreak_watch","pb_lvbo","pb_wvf_confirm","pb_pp_rtv","pb_fly_cd_c",
            "pb_follow_confirm","wyc_spring","wyc_sos","wyc_in_tr","wyc_sow")]
for c in sigcols: D[c] = D[c].fillna(0).astype(np.int8)
edge_any = (D[[c for c in sigcols if c.startswith("EDGE=")]].sum(1) > 0).astype(np.int8)
X = {"CONF>0": (D.conf_mine.fillna(-99) > 0).astype(np.int8), "TURNP>=50": (D.turn_plus.fillna(-1) >= 50).astype(np.int8), "R2X": D.r2x, "REV_ECHO": D.echo.fillna(0).astype(float).astype(np.int8)}
X["V1 ZR&R2X"] = D["EDGE=Zone-Retest"] & X["R2X"]; X["V2 T3RS&ZR"] = D["EDGE=🎯T3-RS-Dip"] & D["EDGE=Zone-Retest"]
X["V3 R2X&CONF"] = X["R2X"] & X["CONF>0"]; X["V4 ECHO&ZR"] = X["REV_ECHO"] & D["EDGE=Zone-Retest"]
X["V5 CONF&EDGE"] = X["CONF>0"] & edge_any; X["V6 ZR&ECHO&CONF"] = D["EDGE=Zone-Retest"] & X["REV_ECHO"] & X["CONF>0"]
for k, v in X.items(): D[k] = v.astype(np.int8)
LBL = sys.argv[3]; D["y2"] = ((D.y == 1) & (D.fmax20 >= D.c + 2 * D.atr)).astype(float); D.loc[D.y.isna(), "y2"] = np.nan; D["y"] = D[LBL]; D["clv"] = (D.c - D.l) / D.atr; D = D[D.y.notna()].reset_index(drop=True)
d = D.d.to_numpy(); yr = np.array([x[:4] for x in d]); MINE = (d <= "2023-12-31"); VER = ~MINE
pq_ = np.quantile(D.pos20[MINE].dropna(), [.2, .4, .6, .8]); aq = np.quantile(D.atrp[MINE].dropna(), [1/3, 2/3])
cq = np.quantile(D.clv[MINE].dropna(), [.25, .5, .75]); D["st"] = np.digitize(D.pos20.fillna(0), pq_) * 1000 + np.digitize(D.clv.fillna(0), cq) * 100 + np.digitize(D.atrp.fillna(0), aq) * 10 + (yr.astype(int) - 2021)
y = D.y.to_numpy(); xb = D.xbook.to_numpy(); st = D.st.to_numpy(); tk = D.ticker.to_numpy()
days, dix = np.unique(d, return_inverse=True)
base = {}
for name, m in (("MINE", MINE), ("VER", VER)):
    e = pd.Series(y[m]).groupby(st[m]).mean(); base[name] = pd.Series(st).map(e).to_numpy()
for yy in ("2022", "2023", "2024", "2025", "2026"):
    m = yr == yy; e = pd.Series(y[m]).groupby(st[m]).mean(); base[yy] = pd.Series(st).map(e).to_numpy()
cells = [c for c in sigcols if D.loc[MINE, c].sum() >= 300] + list(X)
k = len(cells); Q = 0.05 / k / 2 * 100; rng = np.random.default_rng(1013)
log("candidates", len(D), "MINE", int(MINE.sum()), "VERIFY", int(VER.sum()), "base rate MINE %.3f VER %.3f" % (y[MINE].mean(), y[VER].mean()), "k =", k)
def lift(mask, bname):
    e = base[bname]; s = mask & np.isfinite(e)
    return y[s].sum() / max(e[s].sum(), 1e-9)
def lift_ci(mask, bname):
    e = base[bname]; s = mask & np.isfinite(e)
    ys = np.bincount(dix[s], weights=y[s], minlength=len(days)); es = np.bincount(dix[s], weights=e[s], minlength=len(days))
    keep = es > 0; ys, es = ys[keep], es[keep]
    I = rng.integers(0, len(ys), (1000, len(ys))); bs = ys[I].sum(1) / es[I].sum(1)
    return np.percentile(bs, [Q, 100 - Q])
def xdiff(mask, win):
    """same-stratum xbook diff (cell − rest), weighted; day-clustered CI."""
    ok = win & np.isfinite(xb); Z = pd.DataFrame({"st": st[ok], "g": mask[ok].astype(int), "x": xb[ok], "dd": dix[ok]})
    scs, sidx = np.unique(Z.st, return_inverse=True); dd, ddx = np.unique(Z.dd, return_inverse=True)
    ss = np.zeros((len(dd), len(scs), 2)); nn = np.zeros_like(ss)
    np.add.at(ss, (ddx, sidx, Z.g), Z.x); np.add.at(nn, (ddx, sidx, Z.g), 1)
    def est(Sx, Nx):
        mA = Sx[..., 1] / np.maximum(Nx[..., 1], 1); mB = Sx[..., 0] / np.maximum(Nx[..., 0], 1)
        w = np.where((Nx[..., 1] > 0) & (Nx[..., 0] > 0), Nx[..., 1] * Nx[..., 0] / np.maximum(Nx[..., 1] + Nx[..., 0], 1), 0)
        return ((mA - mB) * w).sum(-1) / np.maximum(w.sum(-1), 1e-12)
    pt = est(ss.sum(0), nn.sum(0)); I = rng.integers(0, len(ss), (300, len(ss)))
    bs = np.array([est(ss[i].sum(0), nn[i].sum(0)) for i in I]); lo, hi = np.percentile(bs, [Q, 100 - Q])
    return pt * 100, lo * 100, hi * 100
rows = []
for c in cells:
    m = D[c].to_numpy().astype(bool)
    nM, nV = int((m & MINE).sum()), int((m & VER).sum())
    r = {"cell": c, "nM": nM, "nV": nV, "rawM": y[m & MINE].mean() if nM else np.nan, "liftM": lift(m & MINE, "MINE") if nM else np.nan}
    if nV >= 20:
        lo, hi = lift_ci(m & VER, "VER"); r.update(rawV=y[m & VER].mean(), liftV=lift(m & VER, "VER"), lo=lo, hi=hi)
        for yy in ("2022", "2023", "2024", "2025", "2026"): r[yy] = lift(m & (yr == yy), yy) if (m & (yr == yy)).sum() >= 20 else np.nan
        r["flood"] = pd.Series(tk[m & VER]).value_counts(normalize=True).iloc[0]
        r["xdV"], r["xlo"], r["xhi"] = xdiff(m, VER)
        yrs = [r[yy] for yy in ("2022", "2023", "2024", "2025", "2026") if np.isfinite(r[yy])]
        r["PASS"] = bool(lo > 1 and sum(v > 1 for v in yrs) >= 4 and nV >= 200 and r["flood"] <= 0.2)
        r["ANTI"] = bool(hi < 1 and sum(v < 1 for v in yrs) >= 4 and nV >= 200 and r["flood"] <= 0.2)
    rows.append(r)
T = pd.DataFrame(rows); T.to_parquet(f"{H}/result_a1_{LBL}.parquet", index=False)
T = T.sort_values("liftV", ascending=False)
pd.set_option("display.width", 260); pd.set_option("display.max_rows", 500)
print("k =", k, "Q% =", round(Q, 4)); print(T.round(3).to_string(index=False))
print("PASS", int(T.PASS.sum()), "ANTI", int(T.ANTI.sum()))
json.dump({"k": k, "n_cand": len(D), "base_M": float(y[MINE].mean()), "base_V": float(y[VER].mean()), "PASS": int(T.PASS.sum()), "ANTI": int(T.ANTI.sum())}, open(f"{H}/summary_a1_{LBL}.json", "w"), indent=1)
