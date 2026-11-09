"""WYCK_TRIG_HIST_V1 — sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/wyck_trig_hist_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound, verdict_v3  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
C = json.load(open(f"{H}/data/contract.json"))
STOP_ALL = not SPEC["contract_passed"]
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n
W = pd.read_parquet(f"{H}/data/wt.parquet")
assert len(W) == n and (W.ticker.to_numpy() == bk.tk).all() and (W.d.to_numpy() == bk.D).all(), "frame order differs"
lps, evr, vtr, bar_no = (W[c].to_numpy() for c in ("lps", "evr", "valid_tr", "bar_no")); del W
el = bk.ok & (bar_no >= SPEC["warmup_bars"]) & np.isfinite(M)
win = {w: np.zeros(n, bool) for w in WIN}
ix = np.flatnonzero(el)
for w, (lo, hi) in WIN.items():
    win[w][ix[bk.in_window(ix, lo, hi)]] = True
DES = win["MINE"] | win["VERIFY"]
ctrl = el & (vtr == 1) & (lps == 0) & (evr == 0)
cday = pd.Series(M[ctrl]).groupby(bk.D[ctrl]).agg(["mean", "size"])
log("eligible", int(el.sum()), "range control bars", int(ctrl.sum()), "control days", len(cday))
starts = np.r_[0, np.flatnonzero(bk.tk[1:] != bk.tk[:-1]) + 1]; st_of = np.repeat(starts, np.diff(np.r_[starts, n]))


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def fresh(flag):
    cs = np.r_[0, np.cumsum(flag)]; i = np.arange(n); lo = np.maximum(i - 5, st_of)
    return (flag == 1) & ((cs[i] - cs[lo]) == 0)


def wstat(ev):
    x = M[ev]; d = bk.D[ev]
    if len(x) < 20:
        return {"n": int(len(x))}
    dm = pd.Series(x).groupby(d).mean()
    return {"n": int(len(x)), "days": int(len(dm)), "tickers": int(len(np.unique(bk.tk[ev]))), "M": r3(x.mean()), "M_daymean": r3(dm.mean()),
            "M_median": r3(np.median(x)), "raw": r3(bk.R2[ev].mean()), "raw_median": r3(np.median(bk.R2[ev])), "up": r3((bk.R2[ev] > 0).mean() * 100),
            "A2_matched": r3(np.nanmean(bk.A2[ev]))}


def vs_range(ev):
    mu = cday["mean"].reindex(bk.D[ev]).to_numpy(); k = np.isfinite(mu)
    return ev[k], M[ev[k]] - mu[k]


res = {"spec": f"seal {SEAL}", "contract": C, "tests": {}}
for h, name in (("H1", "lps"), ("H2", "evr")):
    flag = lps if name == "lps" else evr
    T = {"trigger": name}
    if STOP_ALL:
        T["verdict"] = "STOP (contract)"; res["tests"][h] = T; continue
    ev_all = np.flatnonzero(el & (flag == 1))
    for w in WIN:
        T[w] = wstat(ev_all[win[w][ev_all]])
    ev = ev_all[DES[ev_all]]
    T["first_test"] = {"MINE_M": T["MINE"].get("M"), "STOP": bool((T["MINE"].get("M") or -9) < SPEC["first_test_threshold"])}
    V = verdict_v3(bk.R2[ev], M[ev], bk.D[ev], bk.tk[ev], ALPHA, +1, a2=bk.A2[ev])
    T["v3_2004_21"] = V
    e2, x2 = vs_range(ev)
    T["vs_range"] = {"delta": r3(x2.mean()), "block_bound": r3(block_bound(x2, bk.D[e2], ALPHA, +1)), "day_bound": r3(day_bound(x2, bk.D[e2], ALPHA, +1))}
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        ew = ev_all[win[w][ev_all]]; e3, x3 = vs_range(ew); T["vs_range"][w] = r3(x3.mean()) if len(x3) else None
    trig_adds = (T["vs_range"]["MINE"] or -9) >= 0.10 and (T["vs_range"]["VERIFY"] or -9) >= 0.10
    halves = (T["MINE"].get("M") or -9) > 0 and (T["VERIFY"].get("M") or -9) > 0
    base_v = V["verdict"].split(" ")[0]
    if T["first_test"]["STOP"]:
        T["verdict"] = "NULL (first-test STOP)"
    elif base_v == "SUPPORTED" and halves and trig_adds:
        T["verdict"] = "SUPPORTED"
    elif base_v == "SUPPORTED" and halves:
        T["verdict"] = "RANGE_NOT_TRIGGER"
    elif base_v in ("SUPPORTED", "WEAK"):
        T["verdict"] = "WEAK"
    else:
        T["verdict"] = "NULL"
    # descriptive
    fr = fresh(flag); evf = ev[fr[ev]]; evs = ev[~fr[ev]]
    T["fresh_first_bar"] = wstat(evf); T["state_continuing"] = wstat(evs)
    T["bands"] = {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    yy = pd.Series(M[ev]).groupby(bk.D[ev].astype("U4")).mean().round(3); T["years"] = yy.to_dict()
    top = pd.Series(bk.tk[ev]).value_counts().index[:20]; T["top20_removed"] = wstat(ev[~np.isin(bk.tk[ev], top)])
    rng = np.random.default_rng(SPEC["seed"])
    cidx = np.flatnonzero(ctrl & DES); cd = bk.D[cidx]; o = np.argsort(cd, kind="stable"); cidx, cd = cidx[o], cd[o]
    ud, us, uc = np.unique(cd, return_index=True, return_counts=True)
    j = np.searchsorted(ud, bk.D[ev]); okj = (j < len(ud)) & (ud[np.minimum(j, len(ud) - 1)] == bk.D[ev])
    s_, c_ = us[j[okj]], uc[j[okj]]
    P = np.array([M[cidx[s_ + (rng.random(len(s_)) * c_).astype(np.int64)]].mean() for _ in range(200)])
    T["placebo_range_same_day"] = {"mean": r3(P.mean()), "p99": r3(np.percentile(P, 99)), "share_ge_arm": r3((P >= V.get("mkt_mean", 9)).mean())}
    res["tests"][h] = T
    log(h, name, T["verdict"], json.dumps({"MINE": T["MINE"], "VERIFY": T["VERIFY"], "vs_range": T["vs_range"],
                                           "bb": V.get("block_bound"), "years_sign": V.get("years_sign")}, default=str))
res["range_control"] = {w: wstat(np.flatnonzero(ctrl & win[w])) for w in WIN}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
