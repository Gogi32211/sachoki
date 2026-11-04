"""DYNAMIC_PROFILE_V2 — the DYNAMIC_PROFILE_V1 read (Kalman local level + shuffle noise check, changepoints + shuffle p95, SPY trend
× realised-vol regimes, persistence) on every edge-book setup with >= 15,000 fires 2004-21 (descriptive, no seal; user 2026-11-04
"exla dinamiuri profili gavaketot sxva signalebze"). Outcome Book21 A2 (60-bar trail exit), every fire, day-mean."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261124)
bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; D = bk.D; A2 = bk.A2; EL = bk.ok & np.isfinite(A2)
F = pd.concat([pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"), pd.read_parquet(f"{RO}/edge_hist_v2/fires.parquet")])
F["d"] = F.d.astype(str).str[:10]
cnt = F.setup.value_counts(); SETUPS = [s for s in cnt.index if cnt[s] >= 15000 and "🧱OB" not in s]
r_all = bk.rows_of("sym", F.ticker.to_numpy(), F.d.to_numpy()); F["r"] = r_all
F = F[(F.r >= 0)]; F = F[EL[F.r.to_numpy()]]
S = {s: pd.DataFrame({"d": D[g.r.to_numpy()], "a": A2[g.r.to_numpy()]}) for s, g in F.groupby("setup") if s in SETUPS}
log("setups", len(S))
# ---- SPY regime (trend × realised vol), known at t
S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
_a = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
S2 = _a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); _a.close()
SPY = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").reset_index(drop=True)
SPY["trend"] = np.where(SPY.close > SPY.close.ewm(span=200, adjust=False).mean(), "SPY↑", "SPY↓")
rv = np.log(SPY.close).diff().rolling(20).std() * np.sqrt(252)
SPY["vol"] = np.where(rv > rv.rolling(252, min_periods=120).median(), "vol high", "vol low")
SPY = SPY.set_index("d")


def monthly(df):
    dm = df.groupby("d").a.mean()
    m = dm.groupby(dm.index.str[:7]).agg(["mean", "count"])
    s2 = float(dm.var(ddof=1))
    return m["mean"].to_numpy(), m["count"].to_numpy(), m.index.to_numpy(), s2, dm


def kalman_ll(y, R, q, smooth=False):
    """local level, diffuse-ish start (mu0 = first obs, P0 = R0 + 10·var y); returns log-lik (+ smoothed mean / sd)."""
    M = len(y); mu = np.zeros(M); P = np.zeros(M); mp = np.zeros(M); Pp = np.zeros(M)
    m, p = y[0], R[0] + 10 * np.var(y); ll = 0.0
    for t in range(M):
        pp = p + q if t else p
        mp[t], Pp[t] = m, pp
        S_ = pp + R[t]; v = y[t] - m
        if t:
            ll += -0.5 * (np.log(2 * np.pi * S_) + v * v / S_)
        K = pp / S_; m = m + K * v; p = (1 - K) * pp
        mu[t], P[t] = m, p
    if not smooth:
        return ll
    ms, Ps = mu.copy(), P.copy()
    for t in range(M - 2, -1, -1):
        C = P[t] / (P[t] + q) if (P[t] + q) > 0 else 0.0
        ms[t] = mu[t] + C * (ms[t + 1] - mu[t]); Ps[t] = P[t] + C * C * (Ps[t + 1] - (P[t] + q))
    return ll, ms, np.sqrt(np.maximum(Ps, 0))


QG = np.r_[0.0, np.geomspace(1e-4, 4.0, 60)]


def fit_q(y, R):
    lls = np.array([kalman_ll(y, R, q) for q in QG]); i = int(np.argmax(lls))
    return QG[i], 2 * (lls[i] - lls[0])


def segment(y, w, pen):
    """optimal partition (weighted Gaussian cost on y with weights w); returns segment bounds."""
    M = len(y); cw = np.r_[0, np.cumsum(w)]; cy = np.r_[0, np.cumsum(w * y)]; cyy = np.r_[0, np.cumsum(w * y * y)]
    cost = lambda a, b: (cyy[b] - cyy[a]) - (cy[b] - cy[a]) ** 2 / max(cw[b] - cw[a], 1e-12)
    F = np.full(M + 1, np.inf); F[0] = -pen; last = np.zeros(M + 1, int)
    for b in range(1, M + 1):
        best, arg = np.inf, 0
        for a in range(0, b):
            v = F[a] + cost(a, b) + pen
            if v < best:
                best, arg = v, a
        F[b], last[b] = best, arg
    seg = []; b = M
    while b > 0:
        a = last[b]; seg.append((a, b)); b = a
    return seg[::-1]


def dcell(dm, mask):
    v = dm[mask]
    if len(v) < 20:
        return None
    se = v.std(ddof=1) / np.sqrt(len(v))
    return {"days": int(len(v)), "mean": round(float(v.mean()), 2), "lo": round(float(v.mean() - 1.96 * se), 2), "hi": round(float(v.mean() + 1.96 * se), 2)}



OUT = {}
for name, df in S.items():
    y, nd, mon, s2, dm = monthly(df)
    keep = nd >= 3; y, nd, mon = y[keep], nd[keep], mon[keep]
    if len(y) < 60:
        continue
    R = s2 / nd
    q, LR = fit_q(y, R)
    LRs = [fit_q(*(lambda p_: (y[p_], R[p_]))(rng.permutation(len(y))))[1] for _ in range(200)]
    p_lr = float(np.mean(np.array(LRs) >= LR - 1e-9))
    ll, ms, sd = kalman_ll(y, R, q, smooth=True)
    w = 1 / R; pen = 3 * np.log(len(y))
    seg = segment(y, w, pen)
    nseg_noise = [len(segment(y[p_], w[p_], pen)) for p_ in (rng.permutation(len(y)) for _ in range(60))]
    segs = []
    for a, b in seg:
        c = dcell(dm, np.isin(dm.index.str[:7], mon[a:b]))
        segs.append({"from": mon[a], "to": mon[b - 1], **(c or {})})
    tr = SPY.trend.reindex(dm.index).to_numpy(); vo = SPY.vol.reindex(dm.index).to_numpy()
    reg = {f"{t} · {v}": dcell(dm, (tr == t) & (vo == v)) for t in ("SPY↑", "SPY↓") for v in ("vol low", "vol high")}
    yr = dm.groupby(dm.index.str[:4]).mean(); yv = yr.to_numpy()
    ser = pd.Series(y, index=pd.PeriodIndex(mon, freq="M")); ser = ser.reindex(pd.period_range(ser.index.min(), ser.index.max(), freq="M"))
    lo_, hi_ = ser.quantile([.02, .98]); wz = ser.clip(lo_, hi_)
    pers = {"years_pos": f"{int((yv > 0).sum())}/{len(yv)}", "same_sign_next_year": round(float(np.mean(np.sign(yv[:-1]) == np.sign(yv[1:]))), 2),
            "lag1_r_year": round(float(np.corrcoef(yv[:-1], yv[1:])[0, 1]), 2),
            "ac_month": {l: round(float(wz.autocorr(l)), 2) for l in (1, 2, 3, 6, 12)}}
    static = dcell(dm, np.ones(len(dm), bool))
    eras = {e: dcell(dm, (dm.index >= a) & (dm.index <= b)) for e, a, b in
            (("2004-07", "2004", "2007-99"), ("2008-14", "2008", "2014-99"), ("2015-21", "2015", "2021-99"))}
    OUT[name] = {"fires": int(len(df)), "days": int(len(dm)), "months": int(len(y)), "static": static, "eras": eras,
                 "kalman": {"drift_sd_per_year_pp": round(float(np.sqrt(q * 12)), 2), "LR": round(float(LR), 2), "shuffle_p": round(p_lr, 3),
                            "end": round(float(ms[-1]), 2)},
                 "changepoints": {"n": len(seg), "noise_p95": float(np.percentile(nseg_noise, 95)), "segments": segs},
                 "regimes": reg, "persistence": pers,
                 "_series": {"month": mon.tolist(), "k": np.round(ms, 3).tolist()}}
    log(name, static, "drift", OUT[name]["kalman"], "seg", len(seg), "/", OUT[name]["changepoints"]["noise_p95"], "pers", pers)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
log("done", len(OUT))
