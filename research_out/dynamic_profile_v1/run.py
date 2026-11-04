"""DYNAMIC_PROFILE_V1 — descriptive, no seal (user 2026-11-04: "is there dynamic analytics that does not count with one formula?").
For four known signals the edge is read as a TIME CURVE and as a FUNCTION OF CONDITIONS instead of one 20-year number:
  1. monthly day-mean A2 (each day once: mean of the day's fires, then the month's mean of day means; weight = days)
  2. Kalman local level: y_m = mu_m + e_m (var s2 / days_m), mu_m = mu_{m-1} + eta (var q). q by maximum likelihood on a grid
     incl. 0; LR = 2 (ll(q) − ll(0)); NOISE CHECK: the same fit on 300 random reorderings of the months (a static edge in random
     order has no drift) → p = share of shuffles with LR ≥ the real one. RTS-smoothed curve ± 1.96 sd.
  3. changepoints: optimal segmentation of the monthly series (weighted Gaussian cost, penalty 3·ln M per extra segment);
     the same on 300 shuffles → how many segments noise alone produces.
  4. regimes at the fire date: SPY close vs EMA200 × SPY 20-day realised vol vs its trailing 252-day median (both known at t).
  5. persistence of yearly means: same sign next year, lag-1 r; persistence of monthly: lag-1 r.
Signals: 🧊Coil-Floor, Washout (edge_hist_v1 fires 2004-21), E1 earnings reaction (earn_e123_v1 events 2013-23, stored A2),
↑↓↑ WICK sequence (wick_seq3_v1, a sealed NULL, 2004-26). Outcome: Book21 A2 (60-bar trail exit, excess vs date × band × ATR q)."""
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

# ---- events: (date, A2) per fire
def fires(path, setup):
    F = pd.read_parquet(path); F = F[F.setup == setup]
    r = bk.rows_of("sym", F.ticker.to_numpy(), F.d.astype(str).to_numpy()); r = np.unique(r[r >= 0]); r = r[EL[r]]
    return pd.DataFrame({"d": D[r], "a": A2[r]})

S = {}
S["🧊 Coil-Floor"] = fires(f"{RO}/edge_hist_v1/fires.parquet", "🧊Coil-Floor")
S["Washout"] = fires(f"{RO}/edge_hist_v1/fires.parquet", "Washout")
E = pd.read_parquet(f"{RO}/earn_e123_v1/data/events_audit.parquet"); E = E[E.test == "E1"]
S["E1 earnings reaction"] = pd.DataFrame({"d": E.d.astype(str).str[:10].to_numpy(), "a": E.A2.to_numpy(float)})
Q = pd.read_parquet(f"{RO}/wick_seq3_v1/data/seq.parquet", columns=["ticker", "d", "udu"]); Q = Q[Q.udu]
r = bk.rows_of("ticker", Q.ticker.to_numpy(), Q.d.astype(str).to_numpy()); r = np.unique(r[r >= 0]); r = r[EL[r]]
S["↑↓↑ WICK (sealed NULL)"] = pd.DataFrame({"d": D[r], "a": A2[r]})
for k, v in S.items():
    log(k, len(v), v.d.min(), v.d.max())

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
    R = s2 / nd
    q, LR = fit_q(y, R)
    LRs = []
    for _ in range(300):
        p_ = rng.permutation(len(y)); LRs.append(fit_q(y[p_], R[p_])[1])
    p_lr = float(np.mean(np.array(LRs) >= LR - 1e-9))
    ll, ms, sd = kalman_ll(y, R, q, smooth=True)
    # changepoints, standardised so the penalty is in chi2 units
    z = y; w = 1 / R; pen = 3 * np.log(len(y))
    seg = segment(z, w, pen)
    nseg_noise = [len(segment(z[p_], w[p_], pen)) for p_ in (rng.permutation(len(y)) for _ in range(100))]
    segs = []
    for a, b in seg:
        mm = (mon >= mon[a]) & (mon <= mon[b - 1])
        c = dcell(dm, np.isin(dm.index.str[:7], mon[a:b]))
        segs.append({"from": mon[a], "to": mon[b - 1], **(c or {})})
    # regimes
    tr = SPY.trend.reindex(dm.index).to_numpy(); vo = SPY.vol.reindex(dm.index).to_numpy()
    reg = {f"{t} · {v}": dcell(dm, (tr == t) & (vo == v)) for t in ("SPY↑", "SPY↓") for v in ("vol low", "vol high")}
    # persistence
    yr = dm.groupby(dm.index.str[:4]).mean(); yv = yr.to_numpy()
    pers = {"years_pos": f"{int((yv > 0).sum())}/{len(yv)}", "same_sign_next_year": round(float(np.mean(np.sign(yv[:-1]) == np.sign(yv[1:]))), 2),
            "lag1_r_year": round(float(np.corrcoef(yv[:-1], yv[1:])[0, 1]), 2), "lag1_r_month": round(float(np.corrcoef(y[:-1], y[1:])[0, 1]), 2)}
    static = dcell(dm, np.ones(len(dm), bool))
    OUT[name] = {"fires": int(len(df)), "days": int(len(dm)), "months": int(len(y)), "span": f"{mon[0]} .. {mon[-1]}", "static_20y": static,
                 "kalman": {"q": float(q), "drift_sd_per_year_pp": round(float(np.sqrt(q * 12)), 2), "LR_vs_static": round(float(LR), 2),
                            "shuffle_p": round(p_lr, 3), "now": round(float(ms[-1]), 2), "now_lo": round(float(ms[-1] - 1.96 * sd[-1]), 2),
                            "now_hi": round(float(ms[-1] + 1.96 * sd[-1]), 2), "min": round(float(ms.min()), 2), "max": round(float(ms.max()), 2)},
                 "changepoints": {"segments": segs, "n_segments": len(seg), "noise_segments_median": float(np.median(nseg_noise)),
                                  "noise_segments_p95": float(np.percentile(nseg_noise, 95))},
                 "regimes": reg, "persistence": pers,
                 "_series": {"month": mon.tolist(), "y": np.round(y, 3).tolist(), "days": nd.tolist(), "k": np.round(ms, 3).tolist(), "ksd": np.round(sd, 3).tolist()}}
    k = OUT[name]["kalman"]; c = OUT[name]["changepoints"]
    log(name, "static", static, "| kalman drift/yr", k["drift_sd_per_year_pp"], "LR", k["LR_vs_static"], "shuffle p", k["shuffle_p"], "now", k["now"],
        f"[{k['now_lo']},{k['now_hi']}]", "| segments", c["n_segments"], "noise p95", c["noise_segments_p95"], "| persist", pers)
    for s_ in segs:
        log("   seg", s_)
    log("   regimes", reg)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
log("done")
