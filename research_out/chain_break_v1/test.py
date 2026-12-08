"""CHAIN_BREAK_V1 — sealed test. usage (repo root): nice -n 10 backend/.venv/bin/python research_out/chain_break_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); ALPHA = SPEC["tests"]["alpha"]
WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
bk = Book21(first="2004-01-02", last="2026-10-28"); M = bk.market_excess(); D = bk.D; tk = bk.tk; A2 = bk.A2; R2 = bk.R2

EV = {}
for tf in ("1d", "1w"):
    E = pd.read_parquet(f"{H}/data/events_{tf}.parquet")
    E = E[bk.ok[E.row.to_numpy()] & np.isfinite(M[E.row.to_numpy()])].reset_index(drop=True)
    EV[tf] = E
    log(tf, "up exits (liquid-500, ok, M known)", len(E))


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def st(rr):
    if len(rr) < 20:
        return {"n": int(len(rr))}
    return {"n": int(len(rr)), "days": int(len(np.unique(D[rr]))), "tickers": int(len(np.unique(tk[rr]))), "raw": r3(R2[rr].mean()),
            "M": r3(M[rr].mean()), "M_median": r3(np.median(M[rr])), "A2": r3(np.nanmean(A2[rr])), "up": r3((R2[rr] > 0).mean() * 100)}


def dbound(ra, rb, iid=False, mb=20, nb=5000, seed=20261124):
    days = np.unique(np.r_[D[ra], D[rb]]); ia = np.searchsorted(days, D[ra]); ib = np.searchsorted(days, D[rb]); nd = len(days)
    sa = np.bincount(ia, M[ra], nd); wa = np.bincount(ia, minlength=nd).astype(float); sb = np.bincount(ib, M[rb], nd); wb = np.bincount(ib, minlength=nd).astype(float)
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        if iid:
            idx = rng.integers(0, nd, nd)
        else:
            idx = np.empty(nd, np.int64); i = 0
            while i < nd:
                s0 = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); idx[i:i + k] = (s0 + np.arange(k)) % nd; i += k
        out[b] = sa[idx].sum() / max(wa[idx].sum(), 1) - sb[idx].sum() / max(wb[idx].sum(), 1)
    return out


def delta(ra, rb):
    return r3(M[ra].mean() - M[rb].mean()) if len(ra) and len(rb) else None


ERAS = [("2004-07", "2004", "2007"), ("2008-12", "2008", "2012"), ("2013-17", "2013", "2017"), ("2018-21", "2018", "2021"), ("2022-26", "2022", "2026")]
TESTS = {"H1": ("1d", lambda E: E.n.to_numpy() >= 3), "H2": ("1d", lambda E: (E.n.to_numpy() >= 3) & (E.trend.to_numpy() == "up")),
         "H3": ("1w", lambda E: E.n.to_numpy() >= 3)}
res = {"spec": f"seal {SEAL}", "events": {tf: int(len(E)) for tf, E in EV.items()}, "tests": {}, "descriptive": {}}
for tf, E in EV.items():
    row = E.row.to_numpy(); W = {w: bk.in_window(row, a, b) for w, (a, b) in WIN.items()}
    res["descriptive"][f"all_up_exits_{tf}_vs_market"] = {w: st(row[W[w]]) for w in WIN}
for h, (tf, armf) in TESTS.items():
    E = EV[tf]; row = E.row.to_numpy(); W = {w: bk.in_window(row, a, b) for w, (a, b) in WIN.items()}
    arm = armf(E); base = E.n.to_numpy() <= 2
    T = {"tf": tf}
    for w in WIN:
        a_, b_ = row[arm & W[w]], row[base & W[w]]
        T[w] = {"arm_share": r3(arm[W[w]].mean()) if W[w].any() else None, "arm": st(a_), "base": st(b_), "delta": delta(a_, b_),
                "delta_A2": r3(np.nanmean(A2[a_]) - np.nanmean(A2[b_])) if len(a_) and len(b_) else None}
    md, ms = T["MINE"]["delta"], T["MINE"]["arm_share"]; mdays = T["MINE"]["arm"].get("days", 0)
    why = []
    if md is None or md < 0.25:
        why.append("MINE Δ < +0.25")
    if ms is None or ms > 0.80:
        why.append("arm share > 0.80")
    if tf == "1w" and mdays < 100:
        why.append("1W arm < 100 weeks in MINE")
    T["STOP"] = bool(why); T["STOP_reason"] = " · ".join(why)
    a_, b_ = row[arm & W["VERIFY"]], row[base & W["VERIFY"]]
    dv = float(M[a_].mean() - M[b_].mean()); armM = float(M[a_].mean())
    bb = float(np.percentile(dbound(a_, b_), 100 * ALPHA)); bi = float(np.percentile(dbound(a_, b_, iid=True), 100 * ALPHA))
    size = len(np.unique(D[a_])) >= 200 and len(np.unique(tk[a_])) >= 100
    T.update({"VERIFY_delta": r3(dv), "VERIFY_arm_M": r3(armM), "block_bound": r3(bb), "iid_bound": r3(bi), "size_ok": bool(size)})
    T["verdict"] = ("NULL (first-test STOP: " + T["STOP_reason"] + ")" if T["STOP"] else
                    "SUPPORTED" if dv >= 0.19 and bb > 0 and armM > 0 and size else "WEAK" if dv >= 0.095 and bi > 0 else "NULL")
    # descriptive
    allw = W["MINE"] | W["VERIFY"] | W["DESC"]; dec = W["MINE"] | W["VERIFY"]
    ra, rb = row[allw & arm], row[allw & base]
    ya = pd.Series(M[ra]).groupby(D[ra].astype("U4")).mean(); yb = pd.Series(M[rb]).groupby(D[rb].astype("U4")).mean()
    T["years"] = {y: r3(v) for y, v in (ya - yb).dropna().items()}
    T["eras"] = {}
    for en, lo, hi in ERAS:
        ea = ra[(D[ra].astype("U4") >= lo) & (D[ra].astype("U4") <= hi)]; eb = rb[(D[rb].astype("U4") >= lo) & (D[rb].astype("U4") <= hi)]
        dd = delta(ea, eb); T["eras"][en] = {"delta": dd, "arm_M": st(ea).get("M"), "n_arm": int(len(ea)), "n_base": int(len(eb)),
                                             "tag": None if dd is None else ("works" if dd >= 0.19 else "against" if dd <= -0.19 else "flat")}
    T["bands"] = {bn: {"delta": delta(row[dec & arm & (bk.band[row] == b)], row[dec & base & (bk.band[row] == b)]),
                       "n_arm": int((dec & arm & (bk.band[row] == b)).sum())} for b, bn in enumerate(("<21", "21-89", ">=89"))}
    q = bk.aq(row)
    T["atr_quintiles"] = {f"q{k}": delta(row[dec & arm & (q == k)], row[dec & base & (q == k)]) for k in range(5)}
    T["atr_matched_delta"] = r3(np.nanmean([v for v in T["atr_quintiles"].values() if v is not None]))
    mk = E.marked.to_numpy()
    T["marked_only"] = {w: {"arm": st(row[arm & mk & W[w]]), "delta": delta(row[arm & mk & W[w]], row[base & mk & W[w]])} for w in WIN}
    n = E.n.to_numpy(); trd = E.trend.to_numpy()
    T["by_n"] = {k: delta(row[dec & arm & m], row[dec & base]) for k, m in (("3", n == 3), ("4", n == 4), ("5+", n >= 5))}
    T["by_trend"] = {k: delta(row[dec & arm & (trd == k)], row[dec & base]) for k in ("up", "flat", "down")}
    hp = E.hpct.to_numpy(); cut = np.nanpercentile(hp[dec], [33.3, 66.7])
    T["by_box_height"] = {k: delta(row[dec & arm & m], row[dec & base & m]) for k, m in
                          (("low", hp <= cut[0]), ("mid", (hp > cut[0]) & (hp <= cut[1])), ("high", hp > cut[1]))}
    top = pd.Series(tk[row[dec & arm]]).value_counts().index[:20].to_numpy(); keep = ~np.isin(tk[row], top)
    T["drop_top20_arm_tickers"] = delta(row[dec & arm & keep], row[dec & base & keep])
    res["tests"][h] = T
    log(h, tf, {k: T[k] for k in ("STOP", "STOP_reason", "VERIFY_delta", "VERIFY_arm_M", "block_bound", "iid_bound", "verdict")},
        "MINE", T["MINE"]["delta"], T["MINE"]["arm_share"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: res["tests"][h]["verdict"] for h in res["tests"]})
