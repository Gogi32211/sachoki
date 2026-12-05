"""SUPERTREND_HIST_V1 — sealed test. usage (repo root):
    taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/supertrend_hist_v1/test.py <seal16> > research_out/supertrend_hist_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path[:0] = [f"{RO}/protocol_v2", f"{ROOT}/backend"]
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from numba import njit
from book2 import Book21, verdict_v3, day_demean
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
WIN["ALL"] = ["2004-01-02", "2026-10-28"]
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; S = 0.0015
t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
r3 = lambda v: None if v is None or not np.isfinite(v) else round(float(v), 3)

# ── frame, features, universe
assert hashlib.sha256(open(f"{H}/data/st.parquet", "rb").read()).hexdigest()[:16] == "d9e1a495ff2c4028", "st.parquet changed"
SPYP = f"{RO}/earn_e123_v1/data/spy_1d.parquet"
bk = Book21(first="2004-01-02", last="2026-10-28")
ST = pd.read_parquet(f"{H}/data/st.parquet", columns=["ticker", "d", "trend", "buy", "sell", "age", "run"])
assert len(ST) == len(bk.tk) and (ST.ticker.to_numpy() == bk.tk).all() and (ST.d.to_numpy() == bk.D.astype(str)).all(), "rows differ"
n = len(bk.tk); idx = np.arange(n); D = bk.D.astype(str); tk = bk.tk
R2 = bk.R2; A2 = bk.A2; M2 = bk.market_excess(); ok = bk.ok
dv = bk.c * bk.B.avg_vol_20d.to_numpy(float)
E = pd.DataFrame({"d": D[ok], "dv": dv[ok]}, index=np.flatnonzero(ok))
L500 = np.zeros(n, bool); L500[E.index[E.groupby("d").dv.rank(ascending=False, method="first").to_numpy() <= 500]] = True
fin = np.isfinite(R2)
ML = day_demean(R2, D, L500 & fin)                                            # decides: R2 − same-day liquid-500 mean
trend = ST.trend.to_numpy(); age = ST.age.to_numpy(); run = ST.run.to_numpy()
buy = ST.buy.to_numpy() & (age >= 50); sell = ST.sell.to_numpy() & (age >= 50)
arm = buy & L500 & fin
INW = {w: bk.in_window(idx, lo, hi) for w, (lo, hi) in WIN.items()}
log("frame", n, "L500 rows", int(L500.sum()), "arm", {w: int((arm & m).sum()) for w, m in INW.items()})


def V(mask, x, side=+1):
    return verdict_v3(R2[mask], x[mask], D[mask], tk[mask], ALPHA, side=side, a2=A2[mask])


def simple(mask, x):
    v = x[mask]; v = v[np.isfinite(v)]
    return {"n": int(len(v)), "mean": r3(v.mean()) if len(v) else None, "median": r3(np.median(v)) if len(v) else None}


OUT = {"name": SPEC["name"], "seal": SEAL, "H1": {}, "descriptive": {}}
for w in WIN:
    OUT["H1"][w] = V(arm & INW[w], ML)
ft = OUT["H1"]["VERIFY"].get("mkt_mean")
OUT["first_test"] = {"H1_VERIFY_mean": ft, "threshold": FT, "stop": bool(ft is None or ft < FT)}
OUT["verdict"] = "NULL (STOPPED by the first test)" if OUT["first_test"]["stop"] else OUT["H1"]["VERIFY"]["verdict"]
hv = OUT["H1"]["HOLDOUT"].get("mkt_mean")
OUT["holdout_flag"] = bool(ft is not None and hv is not None and np.sign(ft) != np.sign(hv))
log("first test", OUT["first_test"], "verdict", OUT["verdict"])
for w in WIN:
    v = OUT["H1"][w]
    log("H1", w, {k: v.get(k) for k in ("n", "days", "tickers", "raw_mean", "raw_median", "up", "mkt_mean", "mkt_median", "a2_mean",
                                         "block_bound", "day_bound", "years_sign", "works_in", "against_in", "verdict")})

DS = OUT["descriptive"]
# price bands
DS["bands"] = {w: {nm: simple(arm & INW[w] & (bk.band == b), ML) for b, nm in enumerate(("<21", "21-89", ">=89"))} for w in WIN}
# full eligible universe
armA = buy & ok & fin
DS["full_universe"] = {w: {k: V(armA & INW[w], M2).get(k) for k in ("n", "days", "tickers", "raw_mean", "mkt_mean", "mkt_median", "block_bound", "years_sign", "verdict")} for w in WIN}
log("full universe", {w: (DS["full_universe"][w]["mkt_mean"], DS["full_universe"][w]["verdict"]) for w in WIN})
# state lens
DS["state_up"] = {w: simple(L500 & fin & INW[w] & (trend == 1), ML) for w in WIN}
DS["state_down"] = {w: simple(L500 & fin & INW[w] & (trend == -1), ML) for w in WIN}
# development lens
DS["development"] = {w: {f"bar{k}": simple(L500 & fin & INW[w] & (trend == 1) & (run == k) & (age >= 50 + k), ML) for k in (1, 2, 3, 5)} for w in WIN}
log("state", {w: (DS["state_up"][w]["mean"], DS["state_down"][w]["mean"]) for w in WIN})
log("development", {w: {k: v["mean"] for k, v in DS["development"][w].items()} for w in WIN})
# momentum-matched contrast: same day × ATR quintile × ret10 quintile
same10 = np.r_[np.full(10, False), tk[10:] == tk[:-10]] & (age >= 10)
c10 = np.r_[np.full(10, np.nan), bk.c[:-10]]; ret10 = np.where(same10, bk.c / c10 - 1, np.nan)
base = L500 & fin & np.isfinite(ret10)
rq = np.full(n, -1); bi = np.flatnonzero(base)
rq[bi] = np.minimum((pd.Series(ret10[bi]).groupby(D[bi]).rank(pct=True).to_numpy() * 5).astype(int), 4)
aq = np.full(n, -1); aq[bi] = bk.aq(bi)
mm = {}
for w in WIN:
    m = base & INW[w]; G = pd.DataFrame({"d": D[m], "a": aq[m], "q": rq[m], "f": buy[m], "x": ML[m]})
    g = G.groupby(["d", "a", "q", "f"]).x.agg(["mean", "size"]).unstack("f")
    g = g.dropna(subset=[("mean", True), ("mean", False)])
    diff = g[("mean", True)] - g[("mean", False)]; wt = g[("size", True)]
    fq = pd.Series(rq[m & buy]).value_counts(normalize=True).sort_index()
    mm[w] = {"matched_diff": r3((diff * wt).sum() / wt.sum()), "flips_in_cells": int(wt.sum()), "flip_ret10_quintile_share": {int(k): r3(v) for k, v in fq.items()}}
DS["momentum_matched"] = mm; log("momentum-matched", mm)
# sell flips (side −)
DS["sell"] = {w: {k: V(sell & L500 & fin & INW[w], ML, -1).get(k) for k in ("n", "days", "mkt_mean", "mkt_median", "block_bound", "years_sign", "verdict")} for w in WIN}
log("sell", {w: (DS["sell"][w]["mkt_mean"], DS["sell"][w]["verdict"]) for w in WIN})
# SPY regime (close vs 200-day SMA on day t)
SP = pd.read_parquet(SPYP).assign(d=lambda x: x.d.astype(str)).set_index("d")
above = (SP.close > SP.close.rolling(200, min_periods=200).mean()).reindex(D).to_numpy()
abv = np.asarray(pd.Series(above).fillna(False).astype(bool)); bel = np.asarray(pd.Series(above).eq(False))
DS["spy_regime"] = {w: {"above200": simple(arm & INW[w] & abv, ML), "below200": simple(arm & INW[w] & bel, ML)} for w in WIN}
log("spy regime", {w: (DS["spy_regime"][w]["above200"]["mean"], DS["spy_regime"][w]["below200"]["mean"]) for w in WIN})
# h20 fixed horizon
h20 = np.full(n, np.nan); hm = L500 & (idx + 21 < bk.ends_of)
j = np.flatnonzero(hm); e = bk.o[j + 1] * (1 + S); h20[j] = (bk.c[j + 20] / e - 1 - S) * 100
Mh20 = day_demean(h20, D, L500 & np.isfinite(h20))
DS["h20"] = {w: {**simple(arm & INW[w], Mh20), "raw": simple(arm & INW[w], h20)["mean"]} for w in WIN}
log("h20", {w: (DS["h20"][w]["mean"], DS["h20"][w]["median"]) for w in WIN})
# years (ALL)
DS["years"] = {y: r3(v) for y, v in pd.Series(ML[arm & INW["ALL"]]).groupby(D[arm & INW["ALL"]].astype("U4")).mean().items()}


@njit(cache=False)
def own_exit(o, c, sell_raw, ends, fires, S, cap):
    r = np.full(len(fires), np.nan); hold = np.zeros(len(fires), np.int64); xb = np.full(len(fires), -1); at_open = np.zeros(len(fires), np.bool_)
    for k in range(len(fires)):
        i = fires[k]; end = ends[i]
        if i + 1 >= end: continue
        e = o[i + 1] * (1 + S); x = -1
        for q in range(i + 1, min(i + cap, end - 1) + 1):
            if sell_raw[q]:
                x = q; break
        if x >= 0 and x + 1 < end:
            r[k] = (o[x + 1] * (1 - S) / e - 1) * 100; xb[k] = x + 1; at_open[k] = True
        else:
            xe = min(i + cap, end - 1) if x < 0 else end - 1
            r[k] = (c[xe] * (1 - S) / e - 1) * 100; xb[k] = xe
        hold[k] = xb[k] - (i + 1)
    return r, hold, xb, at_open


fires = np.flatnonzero(arm & INW["ALL"]).astype(np.int64)
r_own, hold, xb, at_open = own_exit(bk.o, bk.c, ST.sell.to_numpy(), bk.ends_of, fires, S, 250)
so = SP.open; sc = SP.close
spy_in = so.reindex(D[fires + 1]).to_numpy()
spy_out = np.where(at_open, so.reindex(D[xb]).to_numpy(), sc.reindex(D[xb]).to_numpy())
spy_r = (spy_out / spy_in - 1) * 100
OE = {}
for w in WIN:
    m = INW[w][fires]
    if m.sum() < 20:
        continue
    OE[w] = {"n": int(m.sum()), "own_raw_mean": r3(np.nanmean(r_own[m])), "own_raw_median": r3(np.nanmedian(r_own[m])),
             "own_win": r3((r_own[m] > 0).mean() * 100), "hold_median": int(np.median(hold[m])), "hold_mean": r3(hold[m].mean()),
             "spy_same_dates": r3(np.nanmean(spy_r[m])), "own_minus_spy": r3(np.nanmean(r_own[m] - spy_r[m])),
             "own_minus_spy_median": r3(np.nanmedian(r_own[m] - spy_r[m])),
             "book_raw_mean": r3(np.nanmean(R2[fires][m])), "book_raw_median": r3(np.nanmedian(R2[fires][m])), "book_win": r3((R2[fires][m] > 0).mean() * 100),
             "own_per_bar_bp": r3(np.nanmean(r_own[m]) / max(hold[m].mean(), 1) * 100)}
DS["own_exit"] = OE; log("own exit", OE)
OUT["secs"] = round(time.time() - t0)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("bands", json.dumps(DS["bands"], ensure_ascii=False)); log("years", DS["years"]); log("done")
