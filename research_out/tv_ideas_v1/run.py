"""TV_IDEAS_V1 — DESCRIPTIVE (user 2026-12-01 "ki, gaushvi"): 3 untested ideas from the user's TradingView review.
(1) Supply Absorbed / down-day RS: SPY & IWM both ≤ −0.3 % on t; SA = volZ50 ≥ 1.1 & |ret1| ≤ 2 % & RSI14 ≤ 50; RS = ret1 ≥ +0.5 %; RS+ = RS & volZ ≥ 1.1.
(2) AVWAP from the last 5-bar low (anchor = bar with low == lowest(low,5)) crossing above EMA34.
(3) TD-Sequential buy setup 9 (9 consecutive close < close[4], fires on the 9th) and countdown 13 (close ≤ low[2], from setup 9; cancelled by a sell setup 9, restarted by a new buy 9).
OLD HEADER: Z2G_L46_A_V1 — DESCRIPTIVE (user 2026-12-01 "Z2G L46 magali A vs dabali A gazome"). No Book: win/loss h5/h10/h20
(entry open t+1, exit close t+h), vs same-day eligible-bar mean, MFE/MAE over 20 bars, first touch ±10 %.
Bars with tz == Z2G and lsig == L46 on t (zone_pcross daily store, causal) split by frozen v3 A (A ≥ 20 / 10-19 / 1-9 / 0).
Context: all Z2G·L46, all bars. Universes: liquid-500 point-in-time + full eligible. A = in-sample 2004-21, 2022-26 = validated window."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days)
z = np.load(f"{ROOT}/research_out/row_score3/data_scores_freeze_v3.npz"); A = np.full(N, np.nan); A[z["el"]] = z["A"].astype(float)
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "high", "low", "close", "avg_vol_20d"])
assert len(Bx) == N
key = pd.DataFrame({"sym": Bx.sym.astype(str).to_numpy(), "d": Bx.d.astype(str).str[:10].to_numpy(), "i": np.arange(N)})
o, hi, lo, c, av = (Bx[k].to_numpy(float) for k in ("open", "high", "low", "close", "avg_vol_20d")); del Bx

yr = st.year[day]
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
@njit(cache=False)
def path(o, hi, lo, tid, h, t):
    n = len(o); mfe = np.full(n, np.nan); mae = np.full(n, np.nan); first = np.full(n, -9, np.int8)
    for i in range(n - h):
        if tid[i + h] != tid[i] or o[i + 1] <= 0: continue
        e = o[i + 1]; mx = -1e9; mn = 1e9; f = 0
        for k in range(i + 1, i + h + 1):
            up = hi[k] / e - 1; dn = lo[k] / e - 1
            if up > mx: mx = up
            if dn < mn: mn = dn
            if f == 0:
                if up >= t and dn <= -t: f = 2
                elif up >= t: f = 1
                elif dn <= -t: f = -1
        mfe[i] = mx * 100; mae[i] = mn * 100; first[i] = f
    return mfe, mae, first
@njit(cache=False)
def feats(o, hi, lo, c, v, tid):
    n = len(c); av = np.full(n, np.nan); td9 = np.zeros(n, np.bool_); td13 = np.zeros(n, np.bool_)
    s_cnt = 0; b_cnt = 0; cd = -1; num = 0.0; den = 0.0
    for i in range(n):
        new = i == 0 or tid[i] != tid[i - 1]
        if new: s_cnt = 0; b_cnt = 0; cd = -1; num = 0.0; den = 0.0
        # anchor: low == lowest(low, 5) over the same ticker
        if i >= 4 and tid[i - 4] == tid[i]:
            m = lo[i]
            for k in range(1, 5):
                if lo[i - k] < m: m = lo[i - k]
            if lo[i] <= m: num = 0.0; den = 0.0
        tp = (hi[i] + lo[i] + c[i]) / 3.0
        if v[i] > 0 and tp > 0: num += tp * v[i]; den += v[i]
        if den > 0: av[i] = num / den
        if i >= 4 and tid[i - 4] == tid[i]:
            b_cnt = b_cnt + 1 if c[i] < c[i - 4] else 0
            s_cnt = s_cnt + 1 if c[i] > c[i - 4] else 0
            if b_cnt == 9: td9[i] = True; cd = 0
            elif s_cnt == 9: cd = -1
            elif cd >= 0 and i >= 2 and tid[i - 2] == tid[i] and c[i] <= lo[i - 2]:
                cd += 1
                if cd == 13: td13[i] = True; cd = -1
    return av, td9, td13
Bx = pd.read_parquet(paths.BARS, columns=["volume", "rsi_14"]); v = Bx.volume.to_numpy(float); rsi = Bx.rsi_14.to_numpy(float); del Bx
AV, TD9, TD13 = feats(o, hi, lo, c, v, tid)
g = pd.Series(c).groupby(tid)
ema34 = g.transform(lambda s: s.ewm(span=34, adjust=False, min_periods=34).mean()).to_numpy()
pos = pd.Series(tid).groupby(tid).cumcount().to_numpy()
prev = lambda x: np.r_[np.nan, x[:-1]]
samep = np.r_[False, tid[1:] == tid[:-1]]
AVX = (AV > ema34) & (prev(AV) <= prev(ema34)) & samep & (pos >= 60)
ret1 = (c / prev(c) - 1) * 100; ret1[~samep] = np.nan
lv = pd.Series(np.log1p(v)); gv = lv.groupby(tid)
volZ = ((lv - gv.transform(lambda s: s.rolling(50, min_periods=50).mean())) / gv.transform(lambda s: s.rolling(50, min_periods=50).std())).to_numpy()
# SPY / IWM daily returns: hist 1h (≤2021, last bar of day) + app DB index bars
import duckdb
def etf(t):
    S1 = pd.read_parquet(f"/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_{t}.parquet", columns=["date", "close"])
    S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
    con = duckdb.connect(paths.PROD_DB, read_only=True)
    S2 = con.execute(f"SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='{t}' ORDER BY date").fetchdf(); con.close()
    S = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").set_index("d").close
    return (S.pct_change() * 100).reindex(pd.Index(st.days)).to_numpy()
spy, iwm = etf("SPY"), etf("IWM")
MD = (spy <= -0.3) & (iwm <= -0.3)
print("market-down days", int(MD.sum()), "of", len(MD), "| coverage SPY", int(np.isfinite(spy).sum()), "IWM", int(np.isfinite(iwm).sum()), flush=True)
mdb = MD[day]
SA = mdb & (volZ >= 1.1) & (np.abs(ret1) <= 2) & (rsi <= 50)
RSd = mdb & (ret1 >= 0.5); RSp = RSd & (volZ >= 1.1); DNd = mdb & (ret1 < 0)
RET = {f"h{h}": fwd(o, c, tid, h) for h in (5, 10, 20)}
def mkt(r):
    ok = elig & np.isfinite(r); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], r[ok], minlength=nd)
    return r - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
EX = {k: mkt(v_) for k, v_ in RET.items()}
MFE, MAE, FIRST = path(o, hi, lo, tid, 20, 0.10)
U_all = elig & np.isfinite(RET["h20"])
rk = pd.Series(c * av).where(U_all).groupby(day).rank(ascending=False, method="first").to_numpy(); U_liq = U_all & (rk <= 500)
G = {"SA (absorbed, mkt down)": SA, "RS (up ≥0.5 %, mkt down)": RSd, "RS+ (RS + heavy vol)": RSp, "down with mkt (mkt down)": DNd,
     "all bars, mkt-down day": mdb, "AVWAP×EMA34 cross": AVX, "TD buy setup 9": TD9, "TD countdown 13": TD13, "all bars": np.ones(N, bool)}
PER = {"2004-21": yr <= 2021, "2022-26": yr >= 2022}
q = lambda x, p: round(float(np.percentile(x, p)), 1)
def stats(m):
    a = np.flatnonzero(m); out = {"n": int(len(a)), "days": int(len(np.unique(day[a]))), "tickers": int(len(np.unique(tid[a])))}
    for k in ("h5", "h10", "h20"):
        r = RET[k][a]; x = EX[k][a]; f = np.isfinite(r) & np.isfinite(x); r, x = r[f], x[f]
        if len(r) < 30: out[k] = None; continue
        w, l = r[r > 0], r[r <= 0]
        out[k] = {"win%": round(float((r > 0).mean() * 100), 1), "PF": round(float(w.sum() / -l.sum()), 2), "mean": round(float(r.mean()), 2),
                  "median": round(float(np.median(r)), 2), "vs_mkt": round(float(x.mean()), 2), "beat_mkt%": round(float((x > 0).mean() * 100), 1)}
        if k == "h20":
            out["h20_years_vs_mkt"] = {int(y): round(float(v), 2) for y, v in pd.Series(x).groupby(yr[a][f]).mean().items()}
            out["h20_years_win"] = {int(y): round(float(v) * 100, 1) for y, v in pd.Series(r > 0).groupby(yr[a][f]).mean().items()}
    u, d, fi = MFE[a], MAE[a], FIRST[a]; f = np.isfinite(u); u, d, fi = u[f], d[f], fi[f]
    if len(u) >= 30:
        out["path20"] = {"up_med": round(float(np.median(u)), 1), "up_p25_p75": [q(u, 25), q(u, 75)], "down_med": round(float(np.median(d)), 1),
                         "down_p25_p75": [q(d, 25), q(d, 75)], "up>=10%": round(float((u >= 10).mean() * 100), 1), "down<=-10%": round(float((d <= -10).mean() * 100), 1),
                         "first+10%": round(float((fi == 1).mean() * 100), 1), "first-10%": round(float((fi == -1).mean() * 100), 1)}
    return out
res = {"name": "TV_IDEAS_V1", "status": "DESCRIPTIVE", "cells": {}}
for un, U in (("liquid500", U_liq), ("all", U_all)):
    for pn, P in PER.items():
        for g, m in G.items():
            res["cells"][f"{un} | {pn} | {g}"] = v = stats(m & U & P)
            h = v.get("h20"); p = v.get("path20", {})
            print(f"{un:9} {pn} {g:26} n={v['n']:7} days={v['days']:5}", h and f"h20 win {h['win%']} PF {h['PF']} mean {h['mean']} med {h['median']} vsM {h['vs_mkt']}",
                  "| h5", v["h5"] and (v["h5"]["win%"], v["h5"]["PF"], v["h5"]["vs_mkt"]), "| h10", v["h10"] and (v["h10"]["win%"], v["h10"]["PF"], v["h10"]["vs_mkt"]),
                  "| path", p.get("up_med"), p.get("down_med"), p.get("first+10%"), p.get("first-10%"), flush=True)
for un in ("liquid500", "all"):
    for g in G:
        if g == "all bars": continue
        yy = res["cells"][f"{un} | 2004-21 | {g}"].get("h20_years_vs_mkt", {}) | res["cells"][f"{un} | 2022-26 | {g}"].get("h20_years_vs_mkt", {})
        res[f"{un} | {g} | years>0"] = f"{sum(v_ > 0 for v_ in yy.values())}/{len(yy)}"; print(un, g, "years vs mkt > 0:", res[f"{un} | {g} | years>0"], flush=True)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); print("wrote")
