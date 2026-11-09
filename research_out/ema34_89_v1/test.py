"""EMA34_89_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/ema34_89_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); st_of = starts[sid]
pos = np.arange(n) - st_of
log("frame", n)
X = pd.read_parquet(f"{H}/data/ema.parquet")
r = bk.rows_of("ticker", X.ticker.to_numpy(), X.d.astype(str).to_numpy()); k = r >= 0; log("ema join", round(float((r >= 0).mean()), 4))
E = {}
for c in ("e34", "e89", "e200", "bar_no"):
    E[c] = np.full(n, np.nan); E[c][r[k]] = X[c].to_numpy()[k]
del X


def lag(x, k=1):
    o = np.full(n, np.nan if x.dtype.kind == "f" else False, dtype=x.dtype); o[k:] = x[:-k]; o[pos < k] = np.nan if x.dtype.kind == "f" else False
    return o


e34, e89, e200, c, lo = E["e34"], E["e89"], E["e200"], bk.c, bk.l
up = e34 > e89; up1 = lag(e34) > lag(e89)
Z = up & (c > e89) & (c < e34); R = up & (lo < e89) & (c > e89)
EV = {"H1": up & (lag(e34) <= lag(e89)), "H2": Z & ~lag(Z), "H3": R & ~lag(R), "H4": (e34 < e89) & up1 & (lag(e34) >= lag(e89))}
SIDE = {"H1": 1, "H2": 1, "H3": 1, "H4": -1}
c60 = lag(c.astype(float), 60); RET60 = c / c60 - 1
EL = bk.ok & np.isfinite(M) & (E["bar_no"] >= 200) & np.isfinite(lag(e34)) & np.isfinite(RET60)
ix = np.flatnonzero(EL)
run = np.where(Z, np.arange(n) - np.maximum(np.maximum.accumulate(np.where(~Z, np.arange(n), -1)), st_of - 1), 0)
EV["H2_day2_5"] = Z & (run >= 2) & (run <= 5); SIDE["H2_day2_5"] = 1
log("eligible", len(ix), {h: int((v & EL).sum()) for h, v in EV.items()})
rq = np.full(n, -1); rq[ix] = np.minimum((pd.Series(RET60[ix]).groupby(D[ix]).rank(pct=True).to_numpy() * 5).astype(int), 4)
dayi = np.full(n, -1, np.int64); dayi[ix] = np.unique(D[ix], return_inverse=True)[1]
CELL = np.full(n, -1, np.int64); CELL[ix] = ((dayi[ix] * 3 + bk.band[ix]) * 5 + bk.aq(ix)) * 5 + rq[ix]
win = {w: np.zeros(n, bool) for w in WIN}
for w, (a, b) in WIN.items():
    win[w][ix[bk.in_window(ix, a, b)]] = True
DES = win["MINE"] | win["VERIFY"]
GAP = e34 / e89 - 1

S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
_a = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
S2 = _a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); _a.close()
SPYD = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").reset_index(drop=True)
sd = SPYD.d.to_numpy(); sc = SPYD.close.astype(float).reset_index(drop=True)
spu = (sc > sc.ewm(span=200, adjust=False).mean()).to_numpy()
vol = sc.pct_change().rolling(20).std().to_numpy(); vmed = np.nanmedian(vol[(sd >= "2004-01-01") & (sd <= "2021-12-31")])
reg = (np.where(spu, 0, 2) + (vol > vmed).astype(int)).astype(float); reg[:200] = np.nan
REG = pd.Series(reg, index=sd).reindex(D).fillna(-1).to_numpy().astype(np.int8)
RN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def wstat(ev):
    x = M[ev]
    if len(x) < 20:
        return {"n": int(len(x))}
    dm = pd.Series(x).groupby(D[ev]).mean()
    return {"n": int(len(x)), "days": int(len(dm)), "tickers": int(len(np.unique(tk[ev]))), "M": r3(x.mean()), "M_daymean": r3(dm.mean()),
            "M_median": r3(np.median(x)), "raw": r3(bk.R2[ev].mean()), "raw_median": r3(np.median(bk.R2[ev])), "up": r3((bk.R2[ev] > 0).mean() * 100),
            "A2_matched": r3(np.nanmean(bk.A2[ev]))}


def recent(flag, k=10):
    cs = np.r_[0, np.cumsum(flag)]; i = np.arange(n); lo_ = np.maximum(i - k, st_of)
    return (cs[i + 1] - cs[lo_]) > 0


def block(h, decide):
    side = SIDE[h]; flag = EV[h]; T = {"arm": h, "side": side}
    ctrl = EL & ~recent(EV["H2"] if h == "H2_day2_5" else flag)
    cm = pd.Series(M[ctrl]).groupby(CELL[ctrl]).mean()
    ev_all = np.flatnonzero(EL & flag)
    for w in WIN:
        T[w] = wstat(ev_all[win[w][ev_all]])
    ev = ev_all[DES[ev_all]]
    V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, side, a2=bk.A2[ev]); T["v3_2004_21"] = V

    def vs(e):
        mu = cm.reindex(CELL[e]).to_numpy(); kk = np.isfinite(mu)
        return e[kk], M[e[kk]] - mu[kk], int((~kk).sum())
    e2, x2, dr = vs(ev)
    T["vs_trend"] = {"delta": r3(x2.mean()), "dropped": dr, "block_bound": r3(block_bound(x2, D[e2], ALPHA, side)), "day_bound": r3(day_bound(x2, D[e2], ALPHA, side))}
    for w in WIN:
        _, x3, _ = vs(ev_all[win[w][ev_all]]); T["vs_trend"][w] = r3(x3.mean()) if len(x3) else None
    if decide:
        mm = T["MINE"].get("M"); T["first_test"] = {"MINE_M": mm, "STOP": bool(mm is None or side * mm < SPEC["first_test_threshold"])}
        adds = all(T["vs_trend"][w] is not None and side * T["vs_trend"][w] >= 0.10 for w in ("MINE", "VERIFY"))
        halves = all(T[w].get("M") is not None and side * T[w]["M"] > 0 for w in ("MINE", "VERIFY"))
        bv = V["verdict"].split(" ")[0]
        T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if bv == "SUPPORTED" and halves and adds else
                        "TREND_NOT_LINES" if bv == "SUPPORTED" and halves else "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
    T["bands"] = {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    T["years"] = pd.Series(M[ev_all]).groupby(D[ev_all].astype("U4")).mean().round(3).to_dict()
    T["spy_regime"] = {RN[g]: wstat(ev_all[REG[ev_all] == g]) for g in RN}
    T["e89_vs_e200"] = {"e89>e200": wstat(ev[e89[ev] > e200[ev]]), "e89<=e200": wstat(ev[e89[ev] <= e200[ev]])}
    g = GAP[ev]; q = np.nanpercentile(g, [33.3, 66.7])
    T["gap_terciles"] = {"cuts_pct": [r3(q[0] * 100), r3(q[1] * 100)], "low": wstat(ev[g <= q[0]]), "mid": wstat(ev[(g > q[0]) & (g <= q[1])]), "high": wstat(ev[g > q[1]])}
    top = pd.Series(tk[ev]).value_counts().index[:20]; T["top20_removed"] = wstat(ev[~np.isin(tk[ev], top)])
    T["ret60_median_pct"] = r3(np.median(RET60[ev]) * 100); T["ret60_median_all_pct"] = r3(np.median(RET60[ix]) * 100)
    rng = np.random.default_rng(SPEC["seed"])
    cidx = np.flatnonzero(ctrl & DES); cidx = cidx[np.argsort(CELL[cidx], kind="stable")]; cc = CELL[cidx]
    uc, us, un = np.unique(cc, return_index=True, return_counts=True)
    j = np.searchsorted(uc, CELL[e2]); ok = (j < len(uc)) & (uc[np.minimum(j, len(uc) - 1)] == CELL[e2])
    s_, c_ = us[j[ok]], un[j[ok]]
    P = np.array([M[cidx[s_ + (rng.random(len(s_)) * c_).astype(np.int64)]].mean() for _ in range(200)])
    am = M[e2[ok]].mean()
    T["placebo_same_cell"] = {"mean": r3(P.mean()), "p01": r3(np.percentile(P, 1)), "p99": r3(np.percentile(P, 99)), "arm_M_same_events": r3(am),
                              "share_beyond_arm_on_side": r3((side * P >= side * am).mean())}
    log(h, T.get("verdict", "descr"), json.dumps({w: T[w].get("M") for w in WIN}), "vs_trend", json.dumps(T["vs_trend"]),
        "bb", V.get("block_bound"), V.get("years_sign"))
    return T


res = {"spec": f"seal {SEAL}", "tests": {h: block(h, True) for h in ("H1", "H2", "H3", "H4")}, "descriptive": {"H2_day2_5": block("H2_day2_5", False)}}
res["all_eligible"] = {w: wstat(np.flatnonzero(EL & win[w])) for w in WIN}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
