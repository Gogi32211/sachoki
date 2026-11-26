"""CF_TR_PAIR_V1 — sealed test. usage: nice -n 15 backend/.venv/bin/python research_out/cf_tr_pair_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); LO, HI = SPEC["windows"]["HOLDOUT"]; ALPHA = SPEC["tests"]["alpha"]
bk = Book21(first="2004-01-02", last=HI); M = bk.market_excess(); D = bk.D; tk = bk.tk
E = pd.read_parquet(f"{H}/data/events.parquet"); E["row"] = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy())
E = E[E.row >= 0]; r = E.row.to_numpy(); keep = bk.ok[r] & np.isfinite(M[r]) & bk.in_window(r, LO, HI); E = E[keep].reset_index(drop=True)
row = E.row.to_numpy(); SP = E.spring.to_numpy(); CE = E.ceil.to_numpy()
log("CF events", len(E), "days", E.d.nunique(), "SPRING", int(SP.sum()), "CEIL", int(CE.sum()))


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def wstat(rr):
    rr = np.asarray(rr, np.int64)
    if len(rr) < 10:
        return {"n": int(len(rr))}
    x = M[rr]; dm = pd.Series(x).groupby(D[rr]).mean()
    return {"n": int(len(rr)), "days": int(len(dm)), "tickers": int(len(np.unique(tk[rr]))), "M": r3(x.mean()), "M_daymean": r3(dm.mean()),
            "M_median": r3(np.median(x)), "raw": r3(bk.R2[rr].mean()), "up": r3((bk.R2[rr] > 0).mean() * 100),
            "years": pd.Series(x).groupby(D[rr].astype("U4")).mean().round(3).to_dict(),
            "bands": {bn: r3(M[rr[bk.band[rr] == b]].mean()) if (bk.band[rr] == b).sum() >= 10 else None for b, bn in enumerate(("<21", "21-89", ">=89"))}}


def bound(ra, rb, alpha, side, iid=False, mb=20, nb=5000, seed=20261124):
    days = np.unique(np.r_[D[ra], D[rb]]); ia = np.searchsorted(days, D[ra]); ib = np.searchsorted(days, D[rb]); nd = len(days)
    sa = np.bincount(ia, M[ra], nd); wa = np.bincount(ia, minlength=nd).astype(float)
    sb = np.bincount(ib, M[rb], nd); wb = np.bincount(ib, minlength=nd).astype(float)
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for b in range(nb):
        if iid:
            idx = rng.integers(0, nd, nd)
        else:
            idx = np.empty(nd, np.int64); i = 0
            while i < nd:
                st = rng.integers(nd); L = rng.geometric(1 / mb); k = min(L, nd - i); idx[i:i + k] = (st + np.arange(k)) % nd; i += k
        out[b] = sa[idx].sum() / max(wa[idx].sum(), 1) - sb[idx].sum() / max(wb[idx].sum(), 1)
    return float(np.percentile(out, 100 * alpha)) if side > 0 else float(np.percentile(out, 100 * (1 - alpha)))


def test(name, ma, side, min_days):
    a_, b_ = row[ma], row[~ma]; A, B = wstat(a_), wstat(b_)
    dl = float(M[a_].mean() - M[b_].mean()); bb = bound(a_, b_, ALPHA, side); db = bound(a_, b_, ALPHA, side, iid=True)
    s = side; days = min(A.get("days", 0), B.get("days", 0))
    v = ("CONFIRMED" if s * dl >= 0.19 and s * bb > 0 and days >= min_days else "WEAK" if s * dl >= 0.095 and s * db > 0 else "NULL")
    T = {"arm": name, "side": side, "A": A, "B": B, "delta": r3(dl), "block_bound": r3(bb), "day_bound": r3(db), "min_days": min_days, "verdict": v}
    log(name, v, "Δ", r3(dl), "bb", r3(bb), "db", r3(db), "A", {k: A.get(k) for k in ("n", "days", "M", "M_median", "up")}, "B", {k: B.get(k) for k in ("n", "days", "M", "M_median")})
    return T


res = {"spec": f"seal {SEAL}", "tests": {"H1": test("CF∧SPRING − CF∧¬SPRING", SP, +1, 100), "H2": test("CF∧CEIL − CF∧¬CEIL", CE, -1, 50)}, "descriptive": {}}
d = res["descriptive"]
d["CF_all"] = wstat(row); d["CF_SPRING_noCEIL"] = wstat(row[SP & ~CE])
ev = row[SP]; top = pd.Series(tk[ev]).value_counts().index[:20]; d["CF_SPRING_top20_removed"] = wstat(ev[~np.isin(tk[ev], top)])
log("CF all", {k: d["CF_all"].get(k) for k in ("M", "M_median", "years", "bands")})
log("CF∧SPRING years/bands", res["tests"]["H1"]["A"].get("years"), res["tests"]["H1"]["A"].get("bands"), "top20-", d["CF_SPRING_top20_removed"].get("M"), "¬CEIL", d["CF_SPRING_noCEIL"].get("M"))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
