"""RSI_COIL_MTF_V1 — sealed test. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/rsi_coil_mtf_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from fm import FM  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
bk = Book21(first="2004-01-02", last="2026-10-28"); M = bk.market_excess(); D = bk.D; tk = bk.tk
F = pd.read_parquet(f"{H}/data/mtf.parquet"); F["row"] = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.to_numpy())
F = F[(F.row >= 0)]; F = F[bk.ok[F.row.to_numpy()] & np.isfinite(M[F.row.to_numpy()])].reset_index(drop=True)
row = F.row.to_numpy(); W = {w: bk.in_window(row, a, b) for w, (a, b) in WIN.items()}
log("signals", len(F), {w: int(v.sum()) for w, v in W.items()})
FL = {"F1": F.h1_close >= 60, "F2": F.h1_close < 50, "F3": F.m15_close >= 60, "F4": F.m15_close < 50, "F5": F.h1_min_ret >= 35, "F6": F.h1_min_ret < 25}
KNOWN = {"F1": F.h1_close.notna(), "F2": F.h1_close.notna(), "F3": F.m15_close.notna(), "F4": F.m15_close.notna(), "F5": F.h1_min_ret.notna(), "F6": F.h1_min_ret.notna()}
SIDE = {"F1": 1, "F2": -1, "F3": 1, "F4": -1, "F5": 1, "F6": None}


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def st(rr):
    if len(rr) < 20:
        return {"n": int(len(rr))}
    return {"n": int(len(rr)), "days": int(len(np.unique(D[rr]))), "tickers": int(len(np.unique(tk[rr]))), "M": r3(M[rr].mean()), "M_median": r3(np.median(M[rr])),
            "raw": r3(bk.R2[rr].mean()), "up": r3((bk.R2[rr] > 0).mean() * 100)}


def dbound(ra, rb, alpha, iid=False, mb=20, nb=5000, seed=20261124):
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


res = {"spec": f"seal {SEAL}", "screen": {}, "descriptive": {}}
for f, m in FL.items():
    m = m.to_numpy(); kn = KNOWN[f].to_numpy(); res["screen"][f] = {}
    for w in WIN:
        a_, b_ = row[m & kn & W[w]], row[~m & kn & W[w]]
        res["screen"][f][w] = {"with": st(a_), "without": st(b_), "delta": r3(M[a_].mean() - M[b_].mean()) if len(a_) and len(b_) else None}
    log(f, SPEC["filters"][f][0], {w: res["screen"][f][w]["delta"] for w in WIN}, "with M", {w: res["screen"][f][w]["with"].get("M") for w in WIN})
sd = {f: (SIDE[f] if SIDE[f] is not None else (1 if (res["screen"][f]["MINE"]["delta"] or 0) >= 0 else -1)) for f in FL}
best = max(FL, key=lambda f: sd[f] * (res["screen"][f]["MINE"]["delta"] or -9))
side = sd[best]; mine = side * res["screen"][best]["MINE"]["delta"]
T = {"chosen": best, "rule": SPEC["filters"][best][0], "side": side, "MINE_side_delta": r3(mine), "STOP": bool(mine < 0.25)}
m = FL[best].to_numpy(); kn = KNOWN[best].to_numpy(); a_, b_ = row[m & kn & W["VERIFY"]], row[~m & kn & W["VERIFY"]]
dv = float(M[a_].mean() - M[b_].mean()); bb = dbound(a_, b_, ALPHA); bi = dbound(a_, b_, ALPHA, iid=True)
bbv = float(np.percentile(bb, 100 * ALPHA)) if side > 0 else float(np.percentile(bb, 100 * (1 - ALPHA)))
biv = float(np.percentile(bi, 100 * ALPHA)) if side > 0 else float(np.percentile(bi, 100 * (1 - ALPHA)))
size = len(np.unique(D[a_])) >= 200 and len(np.unique(tk[a_])) >= 100
T.update({"VERIFY_delta": r3(dv), "VERIFY_side_delta": r3(side * dv), "block_bound": r3(bbv), "iid_bound": r3(biv), "arm": st(a_), "rest": st(b_)})
ya = pd.Series(M[a_]).groupby(D[a_].astype("U4")).mean(); yb = pd.Series(M[b_]).groupby(D[b_].astype("U4")).mean(); yd = (ya - yb).dropna()
T["VERIFY_years_on_side"] = f"{int((side * yd > 0).sum())}/{len(yd)}"
T["verdict"] = ("NULL (first-test STOP)" if T["STOP"] else "SUPPORTED" if side * dv >= 0.19 and side * bbv > 0 and size else
                "WEAK" if side * dv >= 0.095 and side * biv > 0 else "NULL")
res["H1"] = T; log("H1", T)
# descriptive terciles (MINE+VERIFY pooled and per window)
DES = W["MINE"] | W["VERIFY"]
for c in ("h1_close", "m15_close", "h1_min_ret"):
    v = F[c].to_numpy(); q = np.nanpercentile(v[DES], [33.3, 66.7]); qq = np.digitize(v, q)
    res["descriptive"][c] = {"cuts": [r3(x) for x in q], **{w: {f"T{t + 1}": st(row[(qq == t) & np.isfinite(v) & W[w]]) for t in range(3)} for w in WIN}}
    log(c, "cuts", [r3(x) for x in q], {w: [res["descriptive"][c][w][f"T{t + 1}"].get("M") for t in range(3)] for w in WIN})
ev = row[m & kn & DES]; res["descriptive"]["chosen_bands"] = {bn: st(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
f_ = FM(bk, verbose=False); res["descriptive"]["fama_macbeth_chosen_arm"] = f_.test(ev.astype(np.int64), name=best)["windows"]
log("FM", json.dumps(res["descriptive"]["fama_macbeth_chosen_arm"]))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", T["verdict"])
