"""H1_INSIDE_D_V1 — sealed test. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/h1_inside_d_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; BAR = SPEC["bar_numbers"]
bk = Book21(first="2004-01-02", last=WIN["HOLDOUT"][1]); M = bk.market_excess(); D = bk.D; tk = bk.tk
F = pd.read_parquet(f"{H}/data/feat.parquet")
F = F[F.known & bk.ok[F.row.to_numpy()] & np.isfinite(M[F.row.to_numpy()])].reset_index(drop=True)
row = F.row.to_numpy(); W = {w: bk.in_window(row, a, b) for w, (a, b) in WIN.items()}
log("known candidate days", len(F), {w: int(v.sum()) for w, v in W.items()})


def r3(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 3)


def st(rr):
    if len(rr) < 20:
        return {"n": int(len(rr))}
    return {"n": int(len(rr)), "days": int(len(np.unique(D[rr]))), "tickers": int(len(np.unique(tk[rr]))), "M": r3(M[rr].mean()),
            "M_median": r3(np.median(M[rr])), "raw": r3(bk.R2[rr].mean()), "raw_median": r3(np.median(bk.R2[rr])), "up": r3((bk.R2[rr] > 0).mean() * 100)}


def dboot(ra, rb, iid=False, mb=20, nb=5000, seed=20261124):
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


def delta(m, w):
    a_, b_ = row[m & w], row[~m & w]
    return a_, b_, (float(M[a_].mean() - M[b_].mean()) if len(a_) and len(b_) else np.nan)


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
DEC = W["MINE"] | W["VERIFY"]
for h in ("H1", "H2", "H3"):
    m = F[h].to_numpy(); T = {"rule": SPEC["tests"][h]}
    for w in WIN:
        a_, b_, dl = delta(m, W[w]); T[w] = {"arm": st(a_), "base": st(b_), "delta": r3(dl)}
    T["first_test_MINE"] = T["MINE"]["delta"]; T["STOP"] = bool(not (T["MINE"]["delta"] is not None and T["MINE"]["delta"] >= BAR["first_test"]))
    a_, b_, dl = delta(m, DEC)
    bb = dboot(a_, b_); bi = dboot(a_, b_, iid=True)
    T["delta"] = r3(dl); T["block_bound"] = r3(np.percentile(bb, 100 * ALPHA)); T["day_bound"] = r3(np.percentile(bi, 100 * ALPHA))
    ya = pd.Series(M[a_]).groupby(D[a_].astype("U4")).mean(); yb = pd.Series(M[b_]).groupby(D[b_].astype("U4")).mean(); yd = (ya - yb).dropna()
    T["yearly"] = {k: r3(v) for k, v in yd.items()}; T["years_pos"] = int((yd > 0).sum()); T["years_n"] = int(len(yd))
    pos = yd[yd > 0]; T["max_year_share"] = r3(pos.max() / pos.sum()) if len(pos) else None
    T["days"] = int(len(np.unique(D[a_]))); T["tickers"] = int(len(np.unique(tk[a_])))
    T["bands"] = {bn: {"arm": st(a_[bk.band[a_] == b]), "base": st(b_[bk.band[b_] == b])} for b, bn in enumerate(("8-21", "21-89", ">=89"))}
    signs = (T["MINE"]["delta"] or -1) > 0 and (T["VERIFY"]["delta"] or -1) > 0
    sup = (not T["STOP"]) and dl >= BAR["delta"] and T["block_bound"] > 0 and signs and T["years_pos"] >= BAR["years"] and \
        T["days"] >= BAR["days"] and T["tickers"] >= BAR["tickers"] and (T["max_year_share"] or 1) <= BAR["max_year_share"]
    weak = (not T["STOP"]) and dl >= BAR["weak_delta"] and T["day_bound"] > 0
    T["verdict"] = "NULL (first-test STOP)" if T["STOP"] else "SUPPORTED" if sup else "WEAK" if weak else "NULL"
    res["tests"][h] = T
    log(h, {w: T[w]["delta"] for w in WIN}, "pooled", T["delta"], "block", T["block_bound"], "day", T["day_bound"],
        f"years {T['years_pos']}/{T['years_n']}", "days", T["days"], "tk", T["tickers"], "→", T["verdict"])
    log("   arm", {w: T[w]["arm"].get("M") for w in WIN}, "base", {w: T[w]["base"].get("M") for w in WIN},
        "arm median", {w: T[w]["arm"].get("M_median") for w in WIN})
# descriptive
res["descriptive"]["all_candidates"] = {w: st(row[W[w]]) for w in WIN}
res["descriptive"]["by_phase"] = {p: {h: {w: delta(F[h].to_numpy() & (F.ph == p).to_numpy(), W[w] & (F.ph == p).to_numpy())[2] for w in WIN}
                                      for h in ("H1", "H2", "H3")} for p in ("C", "D")}
res["descriptive"]["utb10_ladder"] = {str(k): {w: st(row[(np.minimum(F.utb10.to_numpy(), 4) == k) & W[w]]) for w in WIN} for k in range(5)}
res["descriptive"]["sc10_any"] = {w: delta(F.sc10.to_numpy(), W[w])[2] for w in WIN}
res["descriptive"]["sc10_below_floor"] = {w: delta((F.sc10 & ~F.H1).to_numpy(), W[w])[2] for w in WIN}
log("descriptive", json.dumps({k: res["descriptive"][k] for k in ("by_phase", "sc10_any", "sc10_below_floor")}, default=str))
log("utb ladder M", {k: {w: v[w].get("M") for w in WIN} for k, v in res["descriptive"]["utb10_ladder"].items()})
v = [res["tests"][h]["verdict"] for h in ("H1", "H2", "H3")]
res["verdict"] = f"{sum(x == 'SUPPORTED' for x in v)}/3 SUPPORTED · " + " · ".join(f"{h} {x}" for h, x in zip(("H1", "H2", "H3"), v))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", res["verdict"])
