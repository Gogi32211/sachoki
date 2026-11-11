"""CLUSTER_RS_V1 — sealed test. usage (repo root): nice -n 15 backend/.venv/bin/python research_out/cluster_rs_v1/test.py <seal16>"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402
from fm import FM, CONTROLS, newey_west_t  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}; ALPHA = SPEC["tests"]["alpha"]
bk = Book21(first=WIN["MINE"][0], last=WIN["HOLDOUT"][1]); f = FM(bk)
n = bk.n; D = bk.D; tk = bk.tk; M = bk.market_excess()
P = pd.read_parquet(f"{H}/data/rs_peer.parquet")
pr = bk.rows_of("ticker", P.ticker.to_numpy(), P.d.astype(str).to_numpy()); k = pr >= 0
V = {}
for col in ("rsp20", "rsp10", "rsp40", "rsp20w60"):
    a = np.full(n, np.nan); v = P[col].to_numpy()[k].astype(float); v[v < 0] = np.nan; a[pr[k]] = v; V[col] = a
r = f.C.index.to_numpy(); RS = f.C.rs.to_numpy()
both = np.isfinite(RS) & np.isfinite(V["rsp20"][r])
agree = float((RS[both] == V["rsp20"][r][both]).mean())
log("sampled rows", len(r), "rsp20 known", round(float(np.isfinite(V["rsp20"][r]).mean()), 3), "agreement with sector RS", round(agree, 3))
ix = np.flatnonzero(bk.ok & np.isfinite(M)); AQ = np.full(n, -1); AQ[ix] = bk.aq(ix)
YR = np.array([int(x[:4]) for x in D], np.int16); CELL = ((YR.astype(np.int64) * 3 + bk.band) * 5 + AQ)[r]
EW = {}
for w, (a_, b_) in WIN.items():
    m = np.zeros(n, bool); m[ix[bk.in_window(ix, a_, b_)]] = True; EW[w] = m[r]
EDES = EW["MINE"] | EW["VERIFY"]; ME = M[r]; DE = D[r]
r3 = lambda x: None if x is None or not np.isfinite(x) else round(float(x), 3)


def fm_daily(col, controls):
    df = f.C.copy(); df["signal_bin"] = V[col][r]
    cols = ["signal_bin"] + list(controls)
    return FM._run(FM._prep(df[["day", "y"] + cols], cols), cols)


def fm_summary(Pd, name):
    out = {}
    for w, (a_, b_) in list(WIN.items()) + [("2004-21", (WIN["MINE"][0], WIN["VERIFY"][1]))]:
        p = Pd[(Pd.index >= a_) & (Pd.index <= b_)][name].to_numpy(); m_, t_ = newey_west_t(p, 12)
        out[w] = {"coef": r3(m_), "nw_t": r3(t_), "days": int(len(p))}
    return out


def h2(col):
    ev = (RS == 1) & (V[col][r] == 1); ct = (RS == 1) & (V[col][r] == 0)
    out = {}
    for w in WIN:
        e, c_ = ev & EW[w], ct & EW[w]
        cm = pd.Series(ME[c_]).groupby(CELL[c_]).mean(); mu = cm.reindex(CELL[e]).to_numpy(); kk = np.isfinite(mu)
        out[w] = {"delta": r3((ME[e][kk] - mu[kk]).mean()) if kk.any() else None, "n": int(kk.sum()), "M_intact": r3(ME[e].mean()), "M_broken": r3(ME[c_].mean())}
    e, c_ = ev & EDES, ct & EDES
    cm = pd.Series(ME[c_]).groupby(CELL[c_]).mean(); mu = cm.reindex(CELL[e]).to_numpy(); kk = np.isfinite(mu)
    x = ME[e][kk] - mu[kk]; de = DE[e][kk]
    out["pooled"] = {"delta": r3(x.mean()), "n": int(len(x)), "days": int(len(np.unique(de))), "dropped": int((~kk).sum()),
                     "block_bound": r3(block_bound(x, de, ALPHA, +1)), "day_bound": r3(day_bound(x, de, ALPHA, +1)),
                     "years_pos": f"{int((pd.Series(x).groupby(de.astype('U4')).mean() > 0).sum())}/{len(np.unique(de.astype('U4')))}"}
    return out


res = {"spec": f"seal {SEAL}", "agreement_rsp20_vs_sector_rs": round(agree, 3), "tests": {}, "descriptive": {}}
stop_all = agree > SPEC["first_test"]["agreement_max"]
# H1
Pd = fm_daily("rsp20", CONTROLS); T = fm_summary(Pd, "signal_bin")
T["factor_rs_sector_with_peer"] = fm_summary(Pd, "rs")
mine = T["MINE"]["coef"]; p = T["2004-21"]; stop = stop_all or mine is None or mine < SPEC["first_test"]["mine_min"]
T["first_test"] = {"MINE_coef": mine, "STOP": bool(stop)}
T["verdict"] = ("NULL (first-test STOP)" if stop else
                "SUPPORTED" if p["coef"] >= 0.19 and p["nw_t"] >= 1.96 and all((T[w]["coef"] or -9) > 0 for w in WIN) else
                "WEAK" if p["coef"] > 0 and p["nw_t"] >= 1.645 else "NULL")
res["tests"]["H1"] = T
log("H1", T["verdict"], {w: (T[w]["coef"], T[w]["nw_t"]) for w in list(WIN) + ["2004-21"]}, "sector RS with peer in:", {w: T['factor_rs_sector_with_peer'][w]['coef'] for w in WIN})
# H2
T2 = h2("rsp20"); mine = T2["MINE"]["delta"]; p = T2["pooled"]; stop = stop_all or mine is None or mine < SPEC["first_test"]["mine_min"]
T2["first_test"] = {"MINE_delta": mine, "STOP": bool(stop)}
T2["verdict"] = ("NULL (first-test STOP)" if stop else
                 "SUPPORTED" if p["delta"] >= 0.19 and p["block_bound"] > 0 and all((T2[w]["delta"] or -9) > 0 for w in WIN) else
                 "WEAK" if p["delta"] > 0 and p["day_bound"] > 0 else "NULL")
res["tests"]["H2"] = T2
log("H2", T2["verdict"], {w: (T2[w]["delta"], T2[w]["M_intact"], T2[w]["M_broken"]) for w in WIN}, p)
# descriptive variants
for col in ("rsp10", "rsp40", "rsp20w60"):
    Pv = fm_daily(col, CONTROLS)
    res["descriptive"][col] = {"H1": {w: fm_summary(Pv, "signal_bin")[w]["coef"] for w in WIN}, "H2": {w: h2(col)[w]["delta"] for w in WIN}}
    log(col, res["descriptive"][col])
Pa = fm_daily("rsp20", tuple(c for c in CONTROLS if c != "rs"))
res["descriptive"]["rsp20_without_sector_rs_control"] = {w: fm_summary(Pa, "signal_bin")[w]["coef"] for w in WIN}
log("rsp20 without the sector-RS control", res["descriptive"]["rsp20_without_sector_rs_control"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done", {h: t["verdict"] for h, t in res["tests"].items()})
