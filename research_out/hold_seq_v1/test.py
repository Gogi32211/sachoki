"""HOLD_SEQ_V1 — sealed test. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/hold_seq_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
for nm in ("h1", "h2"):
    got = hashlib.sha256(open(f"{H}/data/{nm}.parquet", "rb").read()).hexdigest()[:16]
    assert got == SPEC["data"][f"{nm}_sha256_16"], f"{nm} changed since sealing"
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)
YR = np.array([int(x[:4]) for x in D], np.int16)
ix = np.flatnonzero(EL); AQ = np.full(n, -1); AQ[ix] = bk.aq(ix)
win = {w: np.zeros(n, bool) for w in WIN}
for w, (a, b) in WIN.items():
    win[w][ix[bk.in_window(ix, a, b)]] = True
DES = win["MINE"] | win["VERIFY"]
r3 = lambda x: None if x is None or not np.isfinite(x) else round(float(x), 3)
log("book", n)


def load(nm):
    T = pd.read_parquet(f"{H}/data/{nm}.parquet")
    T["r"] = bk.rows_of("ticker", T.ticker.to_numpy(), T.d.astype(str).to_numpy())
    m0 = len(T); T = T[T.r >= 0]; T = T[EL[T.r.to_numpy()]].reset_index(drop=True)
    log(nm, "rows", m0, "in book & eligible", len(T))
    return T


def cellid(cols):
    """integer cell id per row (groupby ngroup; pd.factorize(MultiIndex) crashed on the full frame, first run — no outcome printed)."""
    df = pd.DataFrame({f"c{i}": pd.factorize(c)[0] for i, c in enumerate(cols)})
    return df.groupby(list(df.columns), sort=False).ngroup().to_numpy()


def deltas(T, cellcols, wmask):
    """Δ per arm row vs the control mean in its cell (same window); returns per-ticker-day Δ (mean over rows of that day)."""
    T = T[wmask[T.r.to_numpy()]]
    r = T.r.to_numpy()
    cid = cellid([T[c].to_numpy() for c in cellcols] + [YR[r], bk.band[r], AQ[r]])
    ctl = ~T.arm.to_numpy()
    cm = pd.Series(M[r[ctl]]).groupby(cid[ctl]).mean()
    mu = cm.reindex(cid[~ctl]).to_numpy(); k = np.isfinite(mu)
    ra = r[~ctl][k]; dx = M[ra] - mu[k]
    s = pd.DataFrame({"r": ra, "dx": dx}).groupby("r").dx.mean()
    return s.index.to_numpy(), s.to_numpy(), int((~k).sum()), T


def summ(rr, dx):
    if len(dx) < 20:
        return {"n": int(len(dx))}
    return {"delta": r3(dx.mean()), "median": r3(np.median(dx)), "n": int(len(dx)), "days": int(len(np.unique(D[rr]))),
            "tickers": int(len(np.unique(tk[rr])))}


def mstat(rr):
    if len(rr) < 20:
        return {"n": int(len(rr))}
    return {"n": int(len(rr)), "M": r3(M[rr].mean()), "M_median": r3(np.median(M[rr])), "raw": r3(bk.R2[rr].mean()),
            "up": r3((bk.R2[rr] > 0).mean() * 100)}


def run(nm, cellcols, extra):
    T = load(nm); out = {}
    for w in WIN:
        rr, dx, dr, Tw = deltas(T, cellcols, win[w])
        out[w] = summ(rr, dx); out[w]["dropped"] = dr
        ra = np.unique(Tw.r.to_numpy()[Tw.arm.to_numpy()]); rc = np.unique(Tw.r.to_numpy()[~Tw.arm.to_numpy()])
        out[w]["arm_M"] = mstat(ra); out[w]["ctl_M"] = mstat(rc)
    mm = out["MINE"].get("delta"); STOP = mm is None or mm < SPEC["first_test"]["mine_min"]
    rr, dx, dr, Tp = deltas(T, cellcols, DES)
    yr = pd.Series(dx).groupby(D[rr].astype("U4")).mean()
    p = summ(rr, dx); p.update(dropped=dr, block_bound=r3(block_bound(dx, D[rr], ALPHA, +1)), day_bound=r3(day_bound(dx, D[rr], ALPHA, +1)),
                               years_pos=f"{int((yr > 0).sum())}/{len(yr)}", years=yr.round(3).to_dict())
    out["pooled_2004_21"] = p
    sup = (not STOP and p["delta"] >= 0.19 and p["block_bound"] > 0 and (out["MINE"].get("delta") or -9) > 0
           and (out["VERIFY"].get("delta") or -9) > 0 and int((yr > 0).sum()) >= 12 and p["days"] >= 200 and p["tickers"] >= 100)
    out["first_test"] = {"MINE_delta": mm, "STOP": bool(STOP)}
    out["verdict"] = ("NULL (first-test STOP)" if STOP else "SUPPORTED" if sup else
                      "WEAK" if p["delta"] > 0 and p["day_bound"] > 0 else "NULL")
    # descriptive (pooled 2004-21)
    dser = pd.Series(dx, index=rr)
    arm = Tp[Tp.arm].drop_duplicates("r").set_index("r")
    out["bands"] = {bn: summ(rr[bk.band[rr] == b], dx[bk.band[rr] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
    lag = arm.lag.reindex(rr).to_numpy()
    out["lag"] = {k: summ(rr[q], dx[q]) for k, q in (("1-5", lag <= 5), ("6-10", (lag > 5) & (lag <= 10)), ("11-20", lag > 10))}
    top = pd.Series(tk[rr]).value_counts().index[:20]; q = ~np.isin(tk[rr], top); out["top20_removed"] = summ(rr[q], dx[q])
    extra(out, T, Tp, rr, dx, cellcols)
    log(nm, out["verdict"], out["first_test"], {w: out[w].get("delta") for w in WIN}, {k: p[k] for k in ("delta", "median", "block_bound", "day_bound", "years_pos", "days", "tickers")})
    log(nm, "arm/ctl M", {w: (out[w]["arm_M"].get("M"), out[w]["ctl_M"].get("M")) for w in WIN})
    log(nm, "bands", {k: v.get("delta") for k, v in out["bands"].items()}, "lag", {k: (v.get("n"), v.get("delta")) for k, v in out["lag"].items()},
        "top20rm", out["top20_removed"].get("delta"))
    return out


def ex1(out, T, Tp, rr, dx, cellcols):
    big = Tp.setup.value_counts().index[:12]; res = {}
    for s in big:
        S = Tp[Tp.setup == s]; r = S.r.to_numpy()
        cid = cellid([S.agebin.to_numpy(), YR[r], bk.band[r], AQ[r]]); ctl = ~S.arm.to_numpy()
        cm = pd.Series(M[r[ctl]]).groupby(cid[ctl]).mean(); mu = cm.reindex(cid[~ctl]).to_numpy(); k = np.isfinite(mu)
        res[s] = summ(r[~ctl][k], M[r[~ctl][k]] - mu[k])
    out["setups"] = res
    log("H1 setups", {s: (v.get("n"), v.get("delta")) for s, v in res.items()})


def ex2(out, T, Tp, rr, dx, cellcols):
    arm = Tp[Tp.arm].drop_duplicates("r").set_index("r"); ns = arm.n_setups.reindex(rr).to_numpy()
    out["n_setups"] = {"1": summ(rr[ns == 1], dx[ns == 1]), ">=2": summ(rr[ns >= 2], dx[ns >= 2])}
    log("H2 n_setups", {k: (v.get("n"), v.get("delta")) for k, v in out["n_setups"].items()})


res = {"spec": f"seal {SEAL}", "tests": {}}
res["tests"]["H1"] = run("h1", ["setup", "agebin"], ex1)
res["tests"]["H2"] = run("h2", ["agebin"], ex2)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done")
