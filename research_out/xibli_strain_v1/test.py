"""XIBLI_STRAIN_V1 — sealed test. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/xibli_strain_v1/test.py <seal16>"""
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
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)
S = pd.read_parquet(f"{H}/data/strain.parquet")
S["r"] = bk.rows_of("ticker", S.ticker.to_numpy(), S.d.astype(str).to_numpy())
S = S[S.r >= 0]; S = S[EL[S.r.to_numpy()]].drop_duplicates("r").reset_index(drop=True)
log("rows on frame (eligible)", len(S))
r = S.r.to_numpy(); ME = M[r]; DE = D[r]; TE = tk[r]
YR = np.array([int(x[:4]) for x in D], np.int16)
ix = np.flatnonzero(EL); AQ = np.full(n, -1); AQ[ix] = bk.aq(ix)
BASECELL = ((YR.astype(np.int64) * 3 + bk.band) * 5 + AQ)[r]
EW = {}
for w, (a, b) in WIN.items():
    m = np.zeros(n, bool); m[ix[bk.in_window(ix, a, b)]] = True; EW[w] = m[r]
EDES = EW["MINE"] | EW["VERIFY"]
r3 = lambda x: None if x is None or not np.isfinite(x) else round(float(x), 3)


def wstat(k):
    k = np.asarray(k, bool); x = ME[k]
    if k.sum() < 20:
        return {"n": int(k.sum())}
    return {"n": int(k.sum()), "days": int(len(np.unique(DE[k]))), "tickers": int(len(np.unique(TE[k]))), "M": r3(x.mean()),
            "M_median": r3(np.median(x)), "raw": r3(bk.R2[r][k].mean()), "up": r3((bk.R2[r][k] > 0).mean() * 100)}


def contrast(ev, ctl, cell):
    cm = pd.Series(ME[ctl]).groupby(cell[ctl]).mean()
    mu = cm.reindex(cell[ev]).to_numpy(); k = np.isfinite(mu)
    idx = np.flatnonzero(ev)[k]
    return idx, ME[idx] - mu[k], int((~k).sum())


def arms(N):
    pr = S.groupby("d")[f"ret{N}"].rank(pct=True).to_numpy()
    rq = np.minimum((pr * 5).astype(int), 4)
    grp = np.where(pr >= 0.70, 1, np.where(pr <= 0.30, -1, 0))
    ut = np.full(len(S), -1)
    for g in (1, -1):
        k = grp == g
        ut[k] = S[k].groupby("d")[f"U{N}"].rank(pct=True).pipe(lambda s: np.minimum((s * 3).astype(int), 2)).to_numpy()
    cell = BASECELL * 5 + rq
    return grp, ut, cell


def judge(h, grp, ut, cell, g, side, with_verdict=True):
    LO, HI = (grp == g) & (ut == 0), (grp == g) & (ut == 2)
    T = {"low_U": {w: wstat(LO & EW[w]) for w in WIN}, "high_U": {w: wstat(HI & EW[w]) for w in WIN}, "group_all": {w: wstat((grp == g) & EW[w]) for w in WIN}}
    for w in WIN:
        _, x, dr = contrast(LO & EW[w], HI & EW[w], cell); T[w] = {"delta": r3(x.mean()) if len(x) else None, "n": int(len(x)), "dropped": dr}
    i2, x2, dr = contrast(LO & EDES, HI & EDES, cell)
    T["pooled"] = {"delta": r3(x2.mean()), "n": int(len(x2)), "days": int(len(np.unique(DE[i2]))), "tickers": int(len(np.unique(TE[i2]))), "dropped": dr,
                   "block_bound": r3(block_bound(x2, DE[i2], ALPHA, side)), "day_bound": r3(day_bound(x2, DE[i2], ALPHA, side)),
                   "years_side": f"{int((side * pd.Series(x2).groupby(DE[i2].astype('U4')).mean() > 0).sum())}/{len(np.unique(DE[i2].astype('U4')))}"}
    if with_verdict:
        mine = T["MINE"]["delta"]; p = T["pooled"]
        stop = mine is None or (mine < FT["h1_mine_min"] if side > 0 else mine > FT["h2_mine_max"])
        allw = all(T[w]["delta"] is not None and side * T[w]["delta"] > 0 for w in WIN)
        T["first_test"] = {"MINE_delta": mine, "STOP": bool(stop)}
        T["verdict"] = ("NULL (first-test STOP)" if stop else "SUPPORTED" if side * p["delta"] >= 0.19 and side * p["block_bound"] > 0 and allw
                        else "WEAK" if side * p["delta"] > 0 and side * p["day_bound"] > 0 else "NULL")
        ev = LO & EDES
        T["bands_low_U"] = {bn: wstat(ev & (bk.band[r] == b)) for b, bn in enumerate(("<21", "21-89", ">=89"))}
        top = pd.Series(TE[i2]).value_counts().index[:20]; kk = ~np.isin(TE[i2], top)
        T["top20_removed_delta"] = r3(x2[kk].mean())
        T["years"] = pd.Series(x2).groupby(DE[i2].astype("U4")).mean().round(3).to_dict()
    return T


res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
grp, ut, cell = arms(60)
for h, g, side in (("H1", 1, +1), ("H2", -1, -1)):
    T = judge(h, grp, ut, cell, g, side); res["tests"][h] = T
    log(h, T["verdict"], {w: T[w]["delta"] for w in WIN}, T["pooled"], "lowU", {w: T["low_U"][w].get("M") for w in WIN}, "highU", {w: T["high_U"][w].get("M") for w in WIN})
for N in (20, 120):
    g_, u_, c_ = arms(N)
    for nm, g, side in (("winners", 1, +1), ("losers", -1, -1)):
        T = judge(nm, g_, u_, c_, g, side, with_verdict=False)
        res["descriptive"][f"N{N}_{nm}"] = {w: T[w]["delta"] for w in WIN} | {"pooled": T["pooled"]["delta"], "bb": T["pooled"]["block_bound"]}
        log(f"N{N}", nm, res["descriptive"][f"N{N}_{nm}"])
ua = S.groupby("d").U60.rank(pct=True).pipe(lambda s: np.minimum((s * 3).astype(int), 2)).to_numpy()
res["descriptive"]["U60_terciles_all"] = {f"U{q}": {w: wstat((ua == q) & EW[w]).get("M") for w in WIN} for q in range(3)}
log("U60 terciles all stocks", res["descriptive"]["U60_terciles_all"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
