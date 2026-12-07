"""STRUCT_MTF_V1 — sealed test. usage (repo root): nice -n 10 backend/.venv/bin/python research_out/struct_mtf_v1/test.py <seal16>"""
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

E = pd.read_parquet(f"{H}/data/events_1d.parquet")
for tf in ("1h", "15m"):
    C = pd.read_parquet(f"{H}/data/conf_{tf}.parquet").set_index("row")
    E[f"known_{tf}"] = E.row.map(C.known).fillna(False).astype(bool); E[f"conf_{tf}"] = E.row.map(C.confirm).fillna(False).astype(bool)
    E[f"sconf_{tf}"] = E.row.map(C.kinds).fillna("").str.contains("box|tri").to_numpy()
E = E[bk.ok[E.row.to_numpy()] & np.isfinite(M[E.row.to_numpy()])].reset_index(drop=True)
row = E.row.to_numpy(); W = {w: bk.in_window(row, a, b) for w, (a, b) in WIN.items()}
log("1D up events (liquid-500, ok, M known)", len(E), {w: int(v.sum()) for w, v in W.items()})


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
res = {"spec": f"seal {SEAL}", "events": {w: int(v.sum()) for w, v in W.items()}, "tests": {}, "descriptive": {}}
# the 1D mark itself vs the market (all eligible bars have M mean 0 by construction)
res["descriptive"]["all_1d_marks"] = {w: st(row[W[w]]) for w in WIN}
for h, tf in (("H1", "1h"), ("H2", "15m")):
    kn = E[f"known_{tf}"].to_numpy(); cf = E[f"conf_{tf}"].to_numpy()
    T = {"tf": tf}
    for w in WIN:
        a_, b_ = row[kn & cf & W[w]], row[kn & ~cf & W[w]]
        T[w] = {"known_share": r3(kn[W[w]].mean()), "confirmed_share": r3(cf[kn & W[w]].mean()) if (kn & W[w]).any() else None,
                "with": st(a_), "without": st(b_), "delta": delta(a_, b_),
                "delta_A2": r3(np.nanmean(A2[a_]) - np.nanmean(A2[b_])) if len(a_) and len(b_) else None}
    md, ms = T["MINE"]["delta"], T["MINE"]["confirmed_share"]
    T["STOP"] = bool(md is None or md < 0.25 or ms is None or ms > 0.80)
    T["STOP_reason"] = ("MINE Δ < +0.25" if (md is None or md < 0.25) else "") + (" · confirmed share > 0.80" if (ms is None or ms > 0.80) else "")
    a_, b_ = row[kn & cf & W["VERIFY"]], row[kn & ~cf & W["VERIFY"]]
    dv = float(M[a_].mean() - M[b_].mean())
    bb = float(np.percentile(dbound(a_, b_), 100 * ALPHA)); bi = float(np.percentile(dbound(a_, b_, iid=True), 100 * ALPHA))
    size = len(np.unique(D[a_])) >= 200 and len(np.unique(tk[a_])) >= 100
    T.update({"VERIFY_delta": r3(dv), "block_bound": r3(bb), "iid_bound": r3(bi), "size_ok": bool(size)})
    T["verdict"] = ("NULL (first-test STOP: " + T["STOP_reason"].strip(" ·") + ")" if T["STOP"] else
                    "SUPPORTED" if dv >= 0.19 and bb > 0 and size else "WEAK" if dv >= 0.095 and bi > 0 else "NULL")
    # descriptive: years, eras, bands, ATR quintiles, 1D mark kind
    allw = kn & (W["MINE"] | W["VERIFY"] | W["DESC"])
    ra, rb = row[allw & cf], row[allw & ~cf]
    ya = pd.Series(M[ra]).groupby(D[ra].astype("U4")).mean(); yb = pd.Series(M[rb]).groupby(D[rb].astype("U4")).mean()
    T["years"] = {y: r3(v) for y, v in (ya - yb).dropna().items()}
    T["eras"] = {}
    for en, lo, hi in ERAS:
        ea = ra[(D[ra].astype("U4") >= lo) & (D[ra].astype("U4") <= hi)]; eb = rb[(D[rb].astype("U4") >= lo) & (D[rb].astype("U4") <= hi)]
        dd = delta(ea, eb); T["eras"][en] = {"delta": dd, "with_M": st(ea).get("M"), "n_with": int(len(ea)), "n_without": int(len(eb)),
                                             "tag": None if dd is None else ("works" if dd >= 0.19 else "against" if dd <= -0.19 else "flat")}
    dec = kn & (W["MINE"] | W["VERIFY"])
    T["bands"] = {bn: delta(row[dec & cf & (bk.band[row] == b)], row[dec & ~cf & (bk.band[row] == b)]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    q = bk.aq(row)
    T["atr_quintiles"] = {f"q{k}": delta(row[dec & cf & (q == k)], row[dec & ~cf & (q == k)]) for k in range(5)}
    T["atr_matched_delta"] = r3(np.nanmean([v for v in T["atr_quintiles"].values() if v is not None]))
    structural = E.kinds.str.contains("box|tri").to_numpy()
    T["mark_kind"] = {"box/tri involved": delta(row[dec & cf & structural], row[dec & ~cf & structural]),
                      "tl only": delta(row[dec & cf & ~structural], row[dec & ~cf & ~structural])}
    sc = E[f"sconf_{tf}"].to_numpy()
    T["structural_confirm"] = {w: {"with": st(row[kn & sc & W[w]]), "delta_vs_unconfirmed": delta(row[kn & sc & W[w]], row[kn & ~cf & W[w]]),
                                   "delta_vs_tl_only_confirm": delta(row[kn & sc & W[w]], row[kn & cf & ~sc & W[w]])} for w in WIN}
    res["tests"][h] = T
    log(h, tf, {k: T[k] for k in ("STOP", "STOP_reason", "VERIFY_delta", "block_bound", "iid_bound", "verdict")},
        "MINE", T["MINE"]["delta"], T["MINE"]["confirmed_share"])
# both vs neither (descriptive)
kb = E.known_1h.to_numpy() & E.known_15m.to_numpy(); c1 = E.conf_1h.to_numpy(); c2 = E.conf_15m.to_numpy()
res["descriptive"]["both_vs_neither"] = {w: {"both": st(row[kb & c1 & c2 & W[w]]), "neither": st(row[kb & ~c1 & ~c2 & W[w]]),
                                             "delta": delta(row[kb & c1 & c2 & W[w]], row[kb & ~c1 & ~c2 & W[w]])} for w in WIN}
log("both vs neither", {w: res["descriptive"]["both_vs_neither"][w]["delta"] for w in WIN})
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: res["tests"][h]["verdict"] for h in res["tests"]})
