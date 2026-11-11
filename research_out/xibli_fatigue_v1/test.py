"""XIBLI_FATIGUE_V1 — sealed test. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/xibli_fatigue_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test"]
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
E = pd.read_parquet(f"{H}/data/events.parquet")
E["st"] = np.select([E.tests == 2, E.tests <= 4], [0, 1], 2)
E["Dq"] = E.groupby("st").D.transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=False))
E["Mq"] = E.groupby("st").Dmax.transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=False))
# break label (outcome, read only here): any close in t+1..t+20 < S × 0.97 on the same chain
B = pd.read_parquet(STITCHED, columns=["ticker", "d", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True); B["d"] = B.d.astype(str)
key = pd.MultiIndex.from_frame(B[["ticker", "d"]]); ri = key.get_indexer(pd.MultiIndex.from_frame(E[["ticker", "d"]]))
cl = B.close.to_numpy(float); bt = B.ticker.to_numpy(); nb = len(cl)
brk = np.full(len(E), np.nan); thr = E.S.to_numpy() * 0.97
for j, i in enumerate(ri):
    if i < 0 or i + 20 >= nb or bt[i + 20] != bt[i]:
        continue
    brk[j] = float((cl[i + 1:i + 21] < thr[j]).any()) * 100
E["brk"] = brk; del B, key, cl, bt
log("events", len(E), "break label", int(np.isfinite(brk).sum()))
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)
E["r"] = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.astype(str).to_numpy())
E = E[(E.r >= 0)]; E = E[EL[E.r.to_numpy()]].drop_duplicates("r").reset_index(drop=True)
r = E.r.to_numpy()
YR = np.array([int(x[:4]) for x in D], np.int16)
ix = np.flatnonzero(EL); AQ = np.full(n, -1); AQ[ix] = bk.aq(ix)
CELL = ((YR.astype(np.int64) * 3 + bk.band) * 5 + AQ)
ECELL = CELL[r] * 3 + E.st.to_numpy()
EW = {}
for w, (a, b) in WIN.items():
    m = np.zeros(n, bool); m[ix[bk.in_window(ix, a, b)]] = True; EW[w] = m[r]
EDES = EW["MINE"] | EW["VERIFY"]
r3 = lambda x: None if x is None or not np.isfinite(x) else round(float(x), 3)
ME = M[r]; DE = D[r]; TE = tk[r]


def wstat(k):
    k = np.asarray(k, bool); x = ME[k]
    if k.sum() < 20:
        return {"n": int(k.sum())}
    return {"n": int(k.sum()), "days": int(len(np.unique(DE[k]))), "tickers": int(len(np.unique(TE[k]))), "M": r3(x.mean()), "M_median": r3(np.median(x)),
            "raw": r3(bk.R2[r][k].mean()), "up": r3((bk.R2[r][k] > 0).mean() * 100), "break_pct": r3(np.nanmean(E.brk.to_numpy()[k]))}


def contrast(val, ev, ctl):
    cm = pd.Series(val[ctl]).groupby(ECELL[ctl]).mean()
    mu = cm.reindex(ECELL[ev]).to_numpy(); k = np.isfinite(mu) & np.isfinite(val[ev])
    idx = np.flatnonzero(ev)[k]
    return idx, val[idx] - mu[k], int((~k).sum())


HI, LO = (E.Dq == 2).to_numpy(), (E.Dq == 0).to_numpy()
res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
for h, val, side in (("H1", ME, -1), ("H2", E.brk.to_numpy(), +1)):
    T = {}
    for w in WIN:
        i2, x2, dr = contrast(val, HI & EW[w], LO & EW[w]); T[w] = {"delta": r3(x2.mean()) if len(x2) else None, "n": int(len(x2)), "dropped": dr}
    i2, x2, dr = contrast(val, HI & EDES, LO & EDES)
    T["pooled"] = {"delta": r3(x2.mean()), "n": int(len(x2)), "days": int(len(np.unique(DE[i2]))), "dropped": dr,
                   "block_bound": r3(block_bound(x2, DE[i2], ALPHA, side)), "day_bound": r3(day_bound(x2, DE[i2], ALPHA, side)),
                   "years_side": f"{int((side * pd.Series(x2).groupby(DE[i2].astype('U4')).mean() > 0).sum())}/{len(np.unique(DE[i2].astype('U4')))}"}
    mine = T["MINE"]["delta"]; p = T["pooled"]
    allw = all(T[w]["delta"] is not None and side * T[w]["delta"] > 0 for w in WIN)
    if h == "H1":
        stop = mine is None or mine > FT["h1_mine_max"]
        T["verdict"] = ("NULL (first-test STOP)" if stop else "SUPPORTED" if p["delta"] <= -0.19 and p["block_bound"] < 0 and allw
                        else "WEAK" if p["delta"] < 0 and p["day_bound"] < 0 else "NULL")
    else:
        stop = mine is None or mine < FT["h2_mine_min_pp"]
        T["verdict"] = "NULL (first-test STOP)" if stop else "SUPPORTED" if p["delta"] >= 3.0 and p["block_bound"] > 0 and allw else "NULL"
    T["first_test"] = {"MINE_delta": mine, "STOP": bool(stop)}
    res["tests"][h] = T
    log(h, T["verdict"], {w: T[w]["delta"] for w in WIN}, p)
# H3
k3 = (E.tests >= 3).to_numpy() & LO
T = {w: wstat(k3 & EW[w]) for w in WIN}
stop = (T["MINE"].get("M") or -9) < FT["h3_mine_min"]
ev = k3 & EDES
V = verdict_v3(bk.R2[r][ev], ME[ev], DE[ev], TE[ev], ALPHA, +1, a2=bk.A2[r][ev]); T["v3_2004_21"] = V
bv = V["verdict"].split(" ")[0]
T["verdict"] = ("NULL (first-test STOP)" if stop else "SUPPORTED" if bv == "SUPPORTED" and all((T[w].get("M") or -9) > 0 for w in WIN)
                else "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
T["first_test"] = {"MINE_M": T["MINE"].get("M"), "STOP": bool(stop)}
T["bands"] = {bn: wstat(ev & (bk.band[r] == b)) for b, bn in enumerate(("<21", "21-89", ">=89"))}
top = pd.Series(TE[ev]).value_counts().index[:20]; T["top20_removed"] = wstat(ev & ~np.isin(TE, top))
res["tests"]["H3"] = T
log("H3", T["verdict"], {w: (T[w].get("M"), T[w].get("n")) for w in WIN}, "bb", V.get("block_bound"), V.get("years_sign"))
# descriptive
grid = {}
for st, sn in enumerate(("tests2", "tests3-4", "tests5+")):
    for q in range(3):
        k = (E.st == st).to_numpy() & (E.Dq == q).to_numpy()
        grid[f"{sn}|Dq{q}"] = {w: (wstat(k & EW[w]).get("M"), wstat(k & EW[w]).get("break_pct")) for w in WIN}
res["descriptive"]["grid_M_break"] = grid
res["descriptive"]["all_retests"] = {w: wstat(EW[w]) for w in WIN}
res["descriptive"]["Dmax_hi_minus_lo"] = {w: r3((lambda a: a[1].mean() if len(a[1]) else np.nan)(contrast(ME, (E.Mq == 2).to_numpy() & EW[w], (E.Mq == 0).to_numpy() & EW[w]))) for w in WIN}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("all retests", {w: (res['descriptive']['all_retests'][w].get('M'), res['descriptive']['all_retests'][w].get('break_pct')) for w in WIN})
for k, v in grid.items():
    log("grid", k, v)
log("Dmax hi-lo", res["descriptive"]["Dmax_hi_minus_lo"])
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
