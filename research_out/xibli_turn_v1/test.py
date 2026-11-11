"""XIBLI_TURN_V1 — sealed test. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/xibli_turn_v1/test.py <seal16>"""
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
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1])
M = bk.market_excess(); n = bk.n; tk = bk.tk; D = bk.D
EL = bk.ok & np.isfinite(M)
T = pd.read_parquet(f"{H}/data/turn.parquet")
T["r"] = bk.rows_of("ticker", T.ticker.to_numpy(), T.d.astype(str).to_numpy())
T = T[T.r >= 0]; T = T[EL[T.r.to_numpy()]].drop_duplicates(["r", "kind"])
X = pd.read_parquet(f"{RO}/xibli_v1/data/events.parquet", columns=["ticker", "d", "kind"]); X = X[X.kind == "hold"]
xr = bk.rows_of("ticker", X.ticker.to_numpy(), X.d.astype(str).to_numpy()); xr = np.unique(xr[(xr >= 0)]); xr = xr[EL[xr]]
YR = np.array([int(x[:4]) for x in D], np.int16)
ix = np.flatnonzero(EL); AQ = np.full(n, -1); AQ[ix] = bk.aq(ix)
CELL = (YR.astype(np.int64) * 3 + bk.band) * 5 + AQ
win = {w: np.zeros(n, bool) for w in WIN}
for w, (a, b) in WIN.items():
    win[w][ix[bk.in_window(ix, a, b)]] = True
DES = win["MINE"] | win["VERIFY"]
r3 = lambda x: None if x is None or not np.isfinite(x) else round(float(x), 3)


def wstat(ev):
    x = M[ev]
    if len(x) < 20:
        return {"n": int(len(x))}
    return {"n": int(len(x)), "days": int(len(np.unique(D[ev]))), "tickers": int(len(np.unique(tk[ev]))), "M": r3(x.mean()),
            "M_median": r3(np.median(x)), "raw": r3(bk.R2[ev].mean()), "raw_median": r3(np.median(bk.R2[ev])),
            "up": r3((bk.R2[ev] > 0).mean() * 100), "A2_matched": r3(np.nanmean(bk.A2[ev]))}


def contrast(ev, ctl):
    cm = pd.Series(M[ctl]).groupby(CELL[ctl]).mean()
    mu = cm.reindex(CELL[ev]).to_numpy(); k = np.isfinite(mu)
    return ev[k], M[ev[k]] - mu[k], int((~k).sum())


rows = lambda kind, q=None: np.sort((T[T.kind == kind] if q is None else T[(T.kind == kind) & q(T)]).r.to_numpy())
EV, CT = rows("hold"), rows("base")
res = {"spec": f"seal {SEAL}", "tests": {}, "descriptive": {}}
H1 = {w: wstat(EV[win[w][EV]]) for w in WIN}
mm = H1["MINE"].get("M"); STOP = mm is None or mm < SPEC["first_test"]["mine_min"]
res["first_test"] = {"MINE_M": mm, "STOP": bool(STOP)}
ev = EV[DES[EV]]
V = verdict_v3(bk.R2[ev], M[ev], D[ev], tk[ev], ALPHA, +1, a2=bk.A2[ev]); H1["v3_2004_21"] = V
bv = V["verdict"].split(" ")[0]
H1["verdict"] = ("NULL (first-test STOP)" if STOP else "SUPPORTED" if bv == "SUPPORTED" and all((H1[w].get("M") or -9) > 0 for w in WIN)
                 else "WEAK" if bv in ("SUPPORTED", "WEAK") else "NULL")
H1["bands"] = {bn: wstat(ev[bk.band[ev] == b]) for b, bn in enumerate(("<21", "21-89", ">=89"))}
H1["years"] = pd.Series(M[EV]).groupby(D[EV].astype("U4")).agg(["mean", "size"]).round(3).to_dict("index")
top = pd.Series(tk[ev]).value_counts().index[:20]; H1["top20_removed"] = wstat(ev[~np.isin(tk[ev], top)])
for nm, q in (("wait1", lambda s: s.wait == 1), ("wait2-5", lambda s: s.wait.between(2, 5)), ("wait6-20", lambda s: s.wait >= 6),
              ("risk<5%", lambda s: s.risk_pct < 5), ("risk5-10%", lambda s: s.risk_pct.between(5, 10)), ("risk>10%", lambda s: s.risk_pct > 10)):
    H1[nm] = wstat(np.intersect1d(ev, rows("hold", q)))
res["tests"]["H1"] = H1
H2 = {}
for w in WIN:
    e2, x2, dr = contrast(EV[win[w][EV]], CT[win[w][CT]])
    H2[w] = {"delta": r3(x2.mean()) if len(x2) else None, "n": int(len(x2)), "dropped": dr}
e2, x2, dr = contrast(ev, CT[DES[CT]])
H2["pooled"] = {"delta": r3(x2.mean()), "n": int(len(x2)), "dropped": dr, "block_bound": r3(block_bound(x2, D[e2], ALPHA, +1)),
                "day_bound": r3(day_bound(x2, D[e2], ALPHA, +1)),
                "years_pos": f"{int((pd.Series(x2).groupby(D[e2].astype('U4')).mean() > 0).sum())}/{len(np.unique(D[e2].astype('U4')))}"}
p = H2["pooled"]
H2["verdict"] = ("NULL (first-test STOP)" if STOP else
                 "SUPPORTED" if p["delta"] >= 0.10 and p["block_bound"] > 0 and all((H2[w]["delta"] or -9) > 0 for w in WIN) else
                 "WEAK" if p["delta"] > 0 and p["day_bound"] > 0 else "NULL")
res["tests"]["H2"] = H2
res["descriptive"]["base_turn"] = {w: wstat(CT[win[w][CT]]) for w in WIN}
res["descriptive"]["hold_direct"] = {w: wstat(xr[win[w][xr]]) for w in WIN}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("first", res["first_test"])
log("H1", H1["verdict"], {w: (H1[w].get("M"), H1[w].get("M_median"), H1[w].get("n")) for w in WIN}, "bb", V.get("block_bound"), V.get("years_sign"))
log("H2", H2["verdict"], {w: H2[w]["delta"] for w in WIN}, p)
log("base_turn", {w: res["descriptive"]["base_turn"][w].get("M") for w in WIN}, "hold_direct", {w: res["descriptive"]["hold_direct"][w].get("M") for w in WIN})
log("wait/risk", {k: (H1[k].get("n"), H1[k].get("M")) for k in ("wait1", "wait2-5", "wait6-20", "risk<5%", "risk5-10%", "risk>10%")})
log("bands", {k: (v.get("n"), v.get("M")) for k, v in H1["bands"].items()}, "top20rm", H1["top20_removed"].get("M"))
