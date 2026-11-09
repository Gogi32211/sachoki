"""FURIE_STACK_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/furie_stack_v1/test.py <seal16>"""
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

X = pd.read_parquet(f"{H}/data/stack.parquet")
r = bk.rows_of("ticker", X.ticker.to_numpy(), X.d.astype(str).to_numpy()); k = r >= 0; log("stack join", round(float(k.mean()), 4))
HAS = np.zeros(n, bool); HAS[r[k]] = True
A = np.zeros(n, bool); A12 = np.zeros(n, bool); B = np.zeros(n, bool); GAP = np.full(n, np.nan, np.float32)
A[r[k]] = X.A.to_numpy()[k] == 1; A12[r[k]] = X.A12.to_numpy()[k] == 1; B[r[k]] = X.B.to_numpy()[k] == 1; GAP[r[k]] = X.gap128.to_numpy()[k]
del X


def lag1(x, fill=False):
    o = np.full(n, fill); o[1:] = x[:-1]; o[pos == 0] = fill
    return o


HAS1 = lag1(HAS)
c20 = np.full(n, np.nan); c20[20:] = bk.c[:-20]; c20[pos < 20] = np.nan
RET20 = bk.c / c20 - 1
EL = bk.ok & np.isfinite(M) & HAS & HAS1 & np.isfinite(RET20)
ix = np.flatnonzero(EL)
FIRST = {"A": A & ~lag1(A), "A12": A12 & ~lag1(A12), "B": B}
E = {s: pd.Series(bk.c).groupby(sid).transform(lambda x: x.ewm(span=s, adjust=False).mean()).to_numpy() for s in (4, 26, 34)}
eA = (bk.c < E[26]) & (bk.c < E[34]) & (E[26] > E[34]) & (pos >= 100)
d4 = np.r_[np.nan, np.diff(E[4])]; d4[pos == 0] = np.nan; up4 = d4 > 0
d34 = np.r_[np.nan, np.diff(E[34])]; d34[pos == 0] = np.nan
FIRST["eA"] = eA & ~lag1(eA); FIRST["eB"] = (E[26] < E[34]) & (d34 < 0) & up4 & ~lag1(up4) & (pos >= 100)
# A continuing: A on t whose first bar was t-1..t-4 (run unbroken)
_ar = np.arange(n); _last = np.maximum.accumulate(np.where(~A, _ar, -1)); run = np.where(A, _ar - np.maximum(_last, st_of - 1), 0)
FIRST["A_day2_5"] = A & (run >= 2) & (run <= 5)
log("eligible", len(ix), {a: int((v & EL).sum()) for a, v in FIRST.items()})
rq = np.full(n, -1); rq[ix] = np.minimum((pd.Series(RET20[ix]).groupby(D[ix]).rank(pct=True).to_numpy() * 5).astype(int), 4)
dayi = np.full(n, -1, np.int64); dayi[ix] = np.unique(D[ix], return_inverse=True)[1]
CELL = np.full(n, -1, np.int64); CELL[ix] = ((dayi[ix] * 3 + bk.band[ix]) * 5 + bk.aq(ix)) * 5 + rq[ix]
win = {w: np.zeros(n, bool) for w in WIN}
for w, (lo, hi) in WIN.items():
    win[w][ix[bk.in_window(ix, lo, hi)]] = True
DES = win["MINE"] | win["VERIFY"]

S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
_a = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
S2 = _a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); _a.close()
SPYD = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").reset_index(drop=True)
sd = SPYD.d.to_numpy(); sc = SPYD.close.astype(float).reset_index(drop=True)
up = (sc > sc.ewm(span=200, adjust=False).mean()).to_numpy()
vol = sc.pct_change().rolling(20).std().to_numpy(); vmed = np.nanmedian(vol[(sd >= "2004-01-01") & (sd <= "2021-12-31")])
reg = (np.where(up, 0, 2) + (vol > vmed).astype(int)).astype(float); reg[:200] = np.nan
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
    cs = np.r_[0, np.cumsum(flag)]; i = np.arange(n); lo = np.maximum(i - k, st_of)
    return (cs[i + 1] - cs[lo]) > 0


CTRL = {"A": EL & ~A, "A12": EL & ~A12, "A_day2_5": EL & ~A, "eA": EL & ~eA, "B": EL & ~recent(B), "eB": EL & ~recent(FIRST["eB"])}


def vs_ctrl(ev, cm):
    mu = cm["mean"].reindex(CELL[ev]).to_numpy(); k = np.isfinite(mu)
    return ev[k], M[ev[k]] - mu[k], int((~k).sum())


def block(key, decide):
    T = {"arm": key}; ctrl = CTRL[key]; cm = pd.Series(M[ctrl]).groupby(CELL[ctrl]).agg(["mean", "size"])
    ev_all = np.flatnonzero(EL & FIRST[key])
    for w in WIN:
        T[w] = wstat(ev_all[win[w][ev_all]])
    ev = ev_all[DES[ev_all]]
    V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, +1, a2=bk.A2[ev]); T["v3_2004_21"] = V
    e2, x2, dr = vs_ctrl(ev, cm)
    T["vs_context"] = {"delta": r3(x2.mean()), "dropped_no_ctrl": dr, "block_bound": r3(block_bound(x2, D[e2], ALPHA, +1)),
                       "day_bound": r3(day_bound(x2, D[e2], ALPHA, +1))}
    for w in WIN:
        ew = ev_all[win[w][ev_all]]; _, x3, _ = vs_ctrl(ew, cm); T["vs_context"][w] = r3(x3.mean()) if len(x3) else None
    if decide:
        T["first_test"] = {"MINE_M": T["MINE"].get("M"), "STOP": bool((T["MINE"].get("M") or -9) < SPEC["first_test_threshold"])}
        adds = (T["vs_context"]["MINE"] or -9) >= 0.10 and (T["vs_context"]["VERIFY"] or -9) >= 0.10
        halves = (T["MINE"].get("M") or -9) > 0 and (T["VERIFY"].get("M") or -9) > 0
        bv = V["verdict"].split(" ")[0]
        T["verdict"] = ("NULL (first-test STOP)" if T["first_test"]["STOP"] else "SUPPORTED" if bv == "SUPPORTED" and halves and adds else
                        "CONTEXT_NOT_ORDER" if bv == "SUPPORTED" and halves else "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
    T["bands"] = {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    T["years"] = pd.Series(M[ev_all]).groupby(D[ev_all].astype("U4")).mean().round(3).to_dict()
    T["spy_regime"] = {RN[g]: wstat(ev_all[REG[ev_all] == g]) for g in RN}
    top = pd.Series(tk[ev]).value_counts().index[:20]; T["top20_removed"] = wstat(ev[~np.isin(tk[ev], top)])
    T["ret20_median_pct"] = r3(np.median(RET20[ev]) * 100); T["ret20_median_all_pct"] = r3(np.median(RET20[ix]) * 100)
    if key == "A":
        g = GAP[ev]; q = np.nanpercentile(g, [33.3, 66.7])
        T["depth_terciles_gap128"] = {"cuts": [r3(q[0]), r3(q[1])], "deep": wstat(ev[g <= q[0]]), "mid": wstat(ev[(g > q[0]) & (g <= q[1])]), "shallow": wstat(ev[g > q[1]])}
    rng = np.random.default_rng(SPEC["seed"])
    cidx = np.flatnonzero(ctrl & DES); o = np.argsort(CELL[cidx], kind="stable"); cidx = cidx[o]; cc = CELL[cidx]
    uc, us, un = np.unique(cc, return_index=True, return_counts=True)
    j = np.searchsorted(uc, CELL[e2]); ok = (j < len(uc)) & (uc[np.minimum(j, len(uc) - 1)] == CELL[e2])
    s_, c_ = us[j[ok]], un[j[ok]]
    P = np.array([M[cidx[s_ + (rng.random(len(s_)) * c_).astype(np.int64)]].mean() for _ in range(200)])
    T["placebo_same_cell"] = {"mean": r3(P.mean()), "p99": r3(np.percentile(P, 99)), "arm_M_same_events": r3(M[e2[ok]].mean()),
                              "share_ge_arm": r3((P >= M[e2[ok]].mean()).mean())}
    log(key, T.get("verdict", "descr"), json.dumps({w: T[w].get("M") for w in WIN}), "vs_ctx", json.dumps(T["vs_context"]),
        "bb", V.get("block_bound"), V.get("years_sign"))
    return T


res = {"spec": f"seal {SEAL}", "tests": {"H1": block("A", True), "H2": block("B", True)}, "descriptive": {}}
for key in ("A12", "eA", "A_day2_5", "eB"):
    res["descriptive"][key] = block(key, False)
res["all_eligible"] = {w: wstat(np.flatnonzero(EL & win[w])) for w in WIN}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
