"""OTT_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/ott_v1/test.py <seal16>
Phase A (H1/H2 entries) on the stitched Book21 frame, then the frame is freed; phase B (H3 exit) on the lake frame."""
import gc, hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, duckdb  # noqa: E401
from numba import njit
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
FT = SPEC["first_test_threshold"]


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def join(bk, path, cols):
    X = pd.read_parquet(path)
    assert not X.duplicated(["ticker", "d"]).any(), "duplicate (ticker, d) in OTT features"
    r = bk.rows_of("ticker", X.ticker.to_numpy(), X.d.astype(str).to_numpy()); k = r >= 0
    out = {}
    for c in cols:
        v = X[c].to_numpy()
        a = np.zeros(bk.n, bool) if v.dtype == bool else np.full(bk.n, np.nan)
        a[r[k]] = v[k]; out[c] = a
    log("OTT join", path.rsplit("/", 1)[-1], "match", round(float(k.mean()), 4)); return out


res = {"spec": f"seal {SEAL}", "run": time.strftime("%FT%T")}

# ═════════ PHASE A — H1 / H2 entries ═════════
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); st_of = starts[sid]
pos = np.arange(n) - st_of
log("frame", n)
O = join(bk, f"{H}/data/ott_stitched.parquet", ["bar_no", "mavg", "buy_support", "buy_turn"])


def lag(x, k=1):
    o = np.full(n, np.nan); o[k:] = x[:-k]; o[pos < k] = np.nan; return o


c = bk.c.astype(float); RET60 = c / lag(c, 60) - 1
EL = bk.ok & np.isfinite(M) & (O["bar_no"] >= 60) & np.isfinite(RET60) & np.isfinite(O["mavg"])
ix = np.flatnonzero(EL)
EV = {"H1": O["buy_support"], "H2": O["buy_turn"]}
log("eligible", len(ix), {h: int((v & EL).sum()) for h, v in EV.items()})
rq = np.full(n, -1); rq[ix] = np.minimum((pd.Series(RET60[ix]).groupby(D[ix]).rank(pct=True).to_numpy() * 5).astype(int), 4)
dayi = np.full(n, -1, np.int64); dayi[ix] = np.unique(D[ix], return_inverse=True)[1]
CELL = np.full(n, -1, np.int64); CELL[ix] = ((dayi[ix] * 3 + bk.band[ix]) * 5 + bk.aq(ix)) * 5 + rq[ix]
win = {w: np.zeros(n, bool) for w in WIN}
for w, (a, b) in WIN.items():
    win[w][ix[bk.in_window(ix, a, b)]] = True
DES = win["MINE"] | win["VERIFY"]
ABOVE = c > O["mavg"]

S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
_a = duckdb.connect(f"{ROOT}/data/studio_analytics.duckdb", read_only=True)
S2 = _a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); _a.close()
SPYD = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").reset_index(drop=True)
sd = SPYD.d.to_numpy(); sc = SPYD.close.astype(float).reset_index(drop=True)
spu = (sc > sc.ewm(span=200, adjust=False).mean()).to_numpy()
vol = sc.pct_change().rolling(20).std().to_numpy(); vmed = np.nanmedian(vol[(sd >= "2004-01-01") & (sd <= "2021-12-31")])
reg = (np.where(spu, 0, 2) + (vol > vmed).astype(int)).astype(float); reg[:200] = np.nan
REG = pd.Series(reg, index=sd).reindex(D).fillna(-1).to_numpy().astype(np.int8)
RN = {0: "SPY↑ calm", 1: "SPY↑ volatile", 2: "SPY↓ calm", 3: "SPY↓ volatile"}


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


def entry_block(h):
    flag = EV[h]; T = {"arm": h, "side": 1}
    ev_all = np.flatnonzero(EL & flag)
    for w in WIN:
        T[w] = wstat(ev_all[win[w][ev_all]])
    ev = ev_all[DES[ev_all]]
    V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, 1, a2=bk.A2[ev]); T["v3_2004_21"] = V
    mm = T["MINE"].get("M"); T["first_test"] = {"MINE_M": mm, "STOP": bool(mm is None or mm < FT[h])}
    yrs = pd.Series(M[ev]).groupby(D[ev].astype("U4")).mean(); ypos = int((yrs > 0).sum())
    a2 = float(np.nanmean(bk.A2[ev])); halves = all(T[w].get("M") is not None and T[w]["M"] > 0 for w in ("MINE", "VERIFY"))
    bv = V["verdict"].split(" ")[0]
    T["gates"] = {"verdict_v3": bv, "A2_pooled": r3(a2), "halves_positive": halves, "years_pos": f"{ypos}/{len(yrs)}"}
    T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else
                    "SUPPORTED" if bv == "SUPPORTED" and a2 >= 0.19 and halves and ypos >= 12 else
                    "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
    ctrl = EL & ~recent(flag); cm = pd.Series(M[ctrl]).groupby(CELL[ctrl]).mean()

    def vs(e):
        mu = cm.reindex(CELL[e]).to_numpy(); kk = np.isfinite(mu); return e[kk], M[e[kk]] - mu[kk], int((~kk).sum())
    e2, x2, dr = vs(ev)
    T["vs_trend"] = {"delta": r3(x2.mean()), "dropped": dr, "block_bound": r3(block_bound(x2, D[e2], ALPHA, 1)), "day_bound": r3(day_bound(x2, D[e2], ALPHA, 1))}
    for w in WIN:
        _, x3, _ = vs(ev_all[win[w][ev_all]]); T["vs_trend"][w] = r3(x3.mean()) if len(x3) else None
    T["bands"] = {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    T["years"] = pd.Series(M[ev_all]).groupby(D[ev_all].astype("U4")).mean().round(3).to_dict()
    T["spy_regime"] = {RN[g]: wstat(ev_all[REG[ev_all] == g]) for g in RN}
    T["close_vs_mavg"] = {"close>MAvg": wstat(ev[ABOVE[ev]]), "close<=MAvg": wstat(ev[~ABOVE[ev]])}
    g = RET60[ev]; q = np.nanpercentile(g, [33.3, 66.7])
    T["ret60_terciles"] = {"cuts_pct": [r3(q[0] * 100), r3(q[1] * 100)], "low": wstat(ev[g <= q[0]]), "mid": wstat(ev[(g > q[0]) & (g <= q[1])]), "high": wstat(ev[g > q[1]])}
    top = pd.Series(tk[ev]).value_counts().index[:20]; T["top20_removed"] = wstat(ev[~np.isin(tk[ev], top)])
    log(h, T["verdict"], json.dumps({w: T[w].get("M") for w in WIN}), "A2", r3(a2), "vs_trend", json.dumps(T["vs_trend"]), "bb", V.get("block_bound"), V.get("years_sign"))
    return T


res["tests"] = {h: entry_block(h) for h in ("H1", "H2")}
res["all_eligible"] = {w: wstat(np.flatnonzero(EL & win[w])) for w in WIN}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
del bk, M, O, EV, CELL, rq, dayi, win, DES, ABOVE, RET60, c, EL, ix, REG; gc.collect(); log("phase A done, frame freed")

# ═════════ PHASE B — H3 exit on the 30 setups' trades ═════════
from analytics import paths  # noqa: E402
from analytics.engine import Store  # noqa: E402
from analytics.n44_why import default_signals  # noqa: E402
from hbook import S_  # noqa: E402


@njit(cache=False)
def ott_exit(o, l, c, sell, idx, ends_of, S):
    """entry open b+1; per bar q: hard stop (gap → open, else −15 %), then the close of q: sell → exit at the open of q+1
    if q+1 is still inside the 60-bar window, else time exit at the close of the last bar. reason 0 time, 1 hard, 2 OTT sell."""
    n = len(idx); out = np.full(n, np.nan); xb = np.full(n, -1); why = np.full(n, -1)
    for k in range(n):
        b = idx[k]; jend = ends_of[b]
        if b + 1 >= jend:
            continue
        e = o[b + 1] * (1 + S)
        if not (e > 0):
            continue
        hd = e * 0.85; end = min(b + 61, jend); r = np.nan; q = b + 1; rs = 0
        for q in range(b + 1, end):
            if q > b + 1 and o[q] <= hd:
                r = o[q] / e - 1 - S; rs = 1; break
            if l[q] <= hd:
                r = -0.15 - S; rs = 1; break
            if sell[q] and q + 1 < end:
                r = o[q + 1] / e - 1 - S; rs = 2; q = q + 1; break
        if r != r:
            r = c[end - 1] / e - 1 - S; q = end - 1; rs = 0
        out[k] = r * 100; xb[k] = q - b; why[k] = rs
    return out, xb, why


st = Store.get(); days = np.asarray(st.days); N = st.N
bk = Book21(first="2004-01-02", last=str(days[-1]), hist=paths.BARS); assert bk.n == N, (bk.n, N)
log("lake frame", N)
O = join(bk, f"{H}/data/ott_lake.parquet", ["bar_no", "sell_support"])
tid = np.asarray(st.tid); Dd = bk.D; band = bk.band
SIG = default_signals()
P = np.array([(i, r) for i, s in enumerate(SIG) for r in st.atom_rows(s)], dtype=np.int64)
P = P[bk.ok[P[:, 1]] & np.isfinite(bk.atrp[P[:, 1]]) & np.isfinite(bk.R2[P[:, 1]]) & (O["bar_no"][P[:, 1]] >= 60)]
U = np.unique(P[:, 1]); log("setup trades", len(P), "unique rows", len(U))
RO_, XB, WHY = ott_exit(bk.o, bk.l, bk.c, O["sell_support"], U, bk.ends_of, S_)
RB = bk.R2[U]; X = RO_ - RB
inw = {w: bk.in_window(U, *WIN[w]) for w in WIN}


def h3_stats(m):
    x = X[m]; k = np.isfinite(x); x, rows = x[k], U[m][k]
    if len(x) < 20:
        return {"n": int(len(x))}
    d = Dd[rows]; yy = pd.Series(x).groupby(d.astype("U4")).mean()
    hb = XB[m][k].astype(float); ro = RO_[m][k]; rb = RB[m][k]; wy = WHY[m][k]
    return {"n": int(len(x)), "days": int(len(np.unique(d))), "tickers": int(len(np.unique(tid[rows]))),
            "x_mean": r3(x.mean()), "x_median": r3(np.median(x)), "ott_mean": r3(ro.mean()), "ott_median": r3(np.median(ro)), "ott_win": r3((ro > 0).mean() * 100),
            "book_mean": r3(rb.mean()), "book_median": r3(np.median(rb)), "book_win": r3((rb > 0).mean() * 100),
            "ott_exit_share": {"time": r3((wy == 0).mean() * 100), "hard_stop": r3((wy == 1).mean() * 100), "ott_sell": r3((wy == 2).mean() * 100)},
            "ott_hold_mean": r3(hb.mean()), "ott_R_per_hold_day": r3(ro.sum() / max(hb.sum(), 1)), "years": yy.round(3).to_dict()}


T3 = {w: h3_stats(inw[w]) for w in WIN}
pool = inw["MINE"] | inw["VERIFY"]; x = X[pool]; kk = np.isfinite(x); x = x[kk]; rows = U[pool][kk]; d = Dd[rows]
yy = pd.Series(x).groupby(d.astype("U4")).mean(); mean = float(x.mean())
bb = block_bound(x, d, ALPHA, +1); db = day_bound(x, d, ALPHA, +1); nd = len(np.unique(d)); nt = len(np.unique(tid[rows]))
mx = T3["MINE"].get("x_mean"); stop = mx is None or mx <= FT["H3"]
halves = all(T3[w].get("x_mean") is not None and T3[w]["x_mean"] > 0 for w in ("MINE", "VERIFY"))
ok = mean >= 0.19 and bb > 0 and halves and int((yy > 0).sum()) >= 12 and nd >= 200 and nt >= 100
T3["pooled_2004_21"] = {"n": int(len(x)), "x_mean": r3(mean), "x_median": r3(np.median(x)), "block_bound": r3(bb), "day_bound": r3(db),
                        "years_pos": f"{int((yy > 0).sum())}/{len(yy)}", "days": nd, "tickers": nt}
T3["first_test"] = {"MINE_x": mx, "STOP": bool(stop)}
T3["verdict"] = "NULL (first-test STOP)" if stop else ("SUPPORTED" if ok else ("WEAK" if (mean >= 0.095 and db > 0) else "NULL"))
pos_ = lambda r: np.searchsorted(U, r)
T3["per_setup_2004_21"] = {}
for i, s in enumerate(SIG):
    rr = np.unique(P[P[:, 0] == i, 1]); m = np.zeros(len(U), bool); m[pos_(rr)] = True; m &= pool
    T3["per_setup_2004_21"][s] = {k_: v for k_, v in h3_stats(m).items() if k_ != "years"}
T3["bands_2004_21"] = {bn: {k_: v for k_, v in h3_stats(pool & (band[U] == b)).items() if k_ != "years"} for b, bn in enumerate(("<21", "21-89", ">=89"))}
res["tests"]["H3"] = T3
log("H3", T3["verdict"], json.dumps({w: T3[w].get("x_mean") for w in WIN}), json.dumps(T3["pooled_2004_21"]))
res["verdict"] = {h: res["tests"][h]["verdict"] for h in ("H1", "H2", "H3")}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", res["verdict"])
