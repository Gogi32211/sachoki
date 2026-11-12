"""RSI_COIL_MTF_HOLD_V1 — sealed single HOLDOUT read. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/rsi_coil_mtf_hold_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); LO, HI = SPEC["window"]["HOLDOUT"]; ALPHA = SPEC["tests"]["alpha"]
bk = Book21(first="2004-01-02", last=HI); M = bk.market_excess(); D = bk.D; tk = bk.tk
F = pd.read_parquet(f"{H}/data/h1hold.parquet"); F["row"] = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.to_numpy())
F = F[(F.row >= 0) & F.h1_min_ret.notna()]; r = F.row.to_numpy(); k = bk.ok[r] & np.isfinite(M[r]) & bk.in_window(r, LO, HI)
F = F[k].reset_index(drop=True); r = F.row.to_numpy(); v = F.h1_min_ret.to_numpy(); f6 = v < 25
log("signals in window", len(r), "F6", int(f6.sum()))


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def st(rr):
    if len(rr) < 20:
        return {"n": int(len(rr))}
    return {"n": int(len(rr)), "days": int(len(np.unique(D[rr]))), "tickers": int(len(np.unique(tk[rr]))), "M": r3(M[rr].mean()), "M_median": r3(np.median(M[rr])),
            "raw": r3(bk.R2[rr].mean()), "raw_median": r3(np.median(bk.R2[rr])), "up": r3((bk.R2[rr] > 0).mean() * 100), "A2": r3(np.nanmean(bk.A2[rr]))}


def boot(ra, rb, iid=False, mb=20, nb=5000, seed=20261124):
    days = np.unique(np.r_[D[ra], D[rb]]); ia = np.searchsorted(days, D[ra]); ib = np.searchsorted(days, D[rb]); nd = len(days)
    sa = np.bincount(ia, M[ra], nd); wa = np.bincount(ia, minlength=nd).astype(float); sb = np.bincount(ib, M[rb], nd); wb = np.bincount(ib, minlength=nd).astype(float)
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        if iid:
            idx = rng.integers(0, nd, nd)
        else:
            idx = np.empty(nd, np.int64); i = 0
            while i < nd:
                s0 = rng.integers(nd); L = rng.geometric(1 / mb); kk = min(L, nd - i); idx[i:i + kk] = (s0 + np.arange(kk)) % nd; i += kk
        out[b] = sa[idx].sum() / max(wa[idx].sum(), 1) - sb[idx].sum() / max(wb[idx].sum(), 1)
    return out


a_, b_ = r[f6], r[~f6]
dl = float(M[a_].mean() - M[b_].mean()); bb = float(np.percentile(boot(a_, b_), 100 * ALPHA)); bi = float(np.percentile(boot(a_, b_, iid=True), 100 * ALPHA))
A = st(a_); size = A["days"] >= 200 and A["tickers"] >= 100
verdict = "SUPPORTED" if dl >= 0.19 and bb > 0 and size else "WEAK" if dl >= 0.095 and bi > 0 else "NULL"
res = {"spec": f"seal {SEAL}", "H1": {"delta": r3(dl), "block_bound": r3(bb), "iid_bound": r3(bi), "F6": A, "rest": st(b_), "verdict": verdict}, "descriptive": {}}
log("H1", res["H1"])
DS = res["descriptive"]
DS["ladder"] = {f"{lo}-{hi}": st(r[(v >= lo) & (v < hi)]) for lo, hi in ((0, 15), (15, 20), (20, 25), (25, 30), (30, 35), (35, 101))}
y = D[r].astype("U4"); DS["years"] = {yy: {"F6": st(r[f6 & (y == yy)]).get("M"), "rest": st(r[~f6 & (y == yy)]).get("M"),
                                              "delta": r3(M[r[f6 & (y == yy)]].mean() - M[r[~f6 & (y == yy)]].mean()) if (f6 & (y == yy)).sum() >= 20 else None} for yy in sorted(set(y))}
aq = bk.aq(r); DS["atr_quintile_delta"] = [r3(M[r[f6 & (aq == q)]].mean() - M[r[~f6 & (aq == q)]].mean()) for q in range(5)]
DS["bands"] = {bn: {"F6": st(r[f6 & (bk.band[r] == b)]).get("M"), "rest": st(r[~f6 & (bk.band[r] == b)]).get("M")} for b, bn in enumerate(("<21", "21-89", ">=89"))}
E = pd.read_parquet(f"{RO}/rsi_coil_retest_v1/data/events.parquet"); E = E[(E.variant == "main") & (E.kind == "signal") & (E.d >= LO)]
ra = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy()); ra = ra[ra >= 0]; ra = ra[bk.ok[ra] & np.isfinite(M[ra]) & bk.in_window(ra, LO, HI)]
unc = np.setdiff1d(ra, r); DS["uncovered_signals"] = st(unc); DS["all_signals_in_window"] = st(ra)
for kx in ("ladder", "years", "atr_quintile_delta", "bands", "uncovered_signals", "all_signals_in_window"):
    log(kx, json.dumps(DS[kx]) if kx != "ladder" else {a: x.get("M") for a, x in DS[kx].items()})
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", verdict)
