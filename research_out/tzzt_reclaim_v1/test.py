"""TZZT_RECLAIM_V1 — sealed test. usage (repo root):
    taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/tzzt_reclaim_v1/test.py <seal16> > research_out/tzzt_reclaim_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, H)
import numpy as np, pandas as pd
from tzzt_frame import build, RO
from book2 import verdict_v3, day_demean
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
assert json.load(open(f"{H}/data/features_meta.json"))["feat_sha16"] == SPEC["data"]["feat_sha16"]
ALPHA = SPEC["tests"]["alpha"]; FT = SPEC["first_test_threshold"]; S = 0.0015
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
r3 = lambda v: None if v is None or not np.isfinite(v) else round(float(v), 3)
X = build(); bk, n, D, tk, idx, TZ, M, L500 = X["bk"], X["n"], X["D"], X["tk"], X["idx"], X["TZ"], X["M"], X["L500"]
R2 = bk.R2; fin = np.isfinite(R2)
M = {k: v & fin for k, v in M.items()}
INW = {w: bk.in_window(idx, lo, hi) for w, (lo, hi) in WIN.items()}
INW["POOLED"] = INW["MINE"] | INW["VERIFY"]
days_u, di = np.unique(D, return_inverse=True); di = di.astype(np.int64)
aq = np.full(n, -1, np.int64); el = np.flatnonzero(bk.ok); aq[el] = bk.aq(el)
kcell = di * 100 + bk.band.astype(np.int64) * 10 + aq


def delta(armm, ctrl, key, val=R2):
    s = pd.Series(val[ctrl]).groupby(key[ctrl]).mean()
    x = np.full(n, np.nan); ia = np.flatnonzero(armm); x[ia] = val[ia] - pd.Series(key[ia]).map(s).to_numpy(float); return x


def V(mask, x, side=+1):
    m = mask & np.isfinite(x); return verdict_v3(R2[m], x[m], D[m], tk[m], ALPHA, side=side)


def simple(mask, x):
    v = x[mask]; v = v[np.isfinite(v)]
    return {"n": int(len(v)), "mean": r3(v.mean()) if len(v) else None, "median": r3(np.median(v)) if len(v) else None}


KEEP = ("n", "days", "tickers", "raw_mean", "raw_median", "up", "mkt_mean", "mkt_median", "block_bound", "day_bound", "years_sign", "max_year_share", "works_in", "against_in", "verdict")
X1 = delta(M["arm"], M["otherT"], kcell)
X1n = delta(M["noreclaim"], M["otherT"], kcell)
mon = np.array([int(d[:4]) * 12 + int(d[5:7]) for d in days_u], np.int64)[di]
s2 = pd.Series(X1n[M["noreclaim"] & np.isfinite(X1n)]).groupby(mon[M["noreclaim"] & np.isfinite(X1n)]).mean()
X2 = np.full(n, np.nan); ia = np.flatnonzero(M["arm"] & np.isfinite(X1)); X2[ia] = X1[ia] - pd.Series(mon[ia]).map(s2).to_numpy(float)
OUT = {"name": SPEC["name"], "seal": SEAL, "H1": {}, "H2": {}, "descriptive": {}}
for w in ("MINE", "VERIFY", "POOLED", "HOLDOUT"):
    OUT["H1"][w] = {k: V(M["arm"] & INW[w], X1).get(k) for k in KEEP}; OUT["H2"][w] = {k: V(M["arm"] & INW[w], X2).get(k) for k in KEEP}
    log("H1", w, OUT["H1"][w]); log("H2", w, OUT["H2"][w])
ft = OUT["H1"]["MINE"]["mkt_mean"]; OUT["first_test"] = {"H1_MINE_mean": ft, "threshold": FT, "stop": bool(ft is None or ft < FT)}


def decide(h):
    P = OUT[h]["POOLED"]; ys = P.get("years_sign") or "0/0"; a, b = (int(v) for v in ys.split("/"))
    v = P["verdict"] or "NULL"
    if v.startswith("SUPPORTED") and not ((OUT[h]["MINE"]["mkt_mean"] or 0) > 0 and (OUT[h]["VERIFY"]["mkt_mean"] or 0) > 0 and a >= 12):
        v = "WEAK (SUPPORTED on pooled but MINE/VERIFY sign or years fail)" if (P["day_bound"] or 0) > 0 else "NULL"
    return v


if OUT["first_test"]["stop"]:
    OUT["verdict"] = {"H1": "NULL (STOPPED by the first test)", "H2": "not tested (STOP) — descriptive only", "k_pass": 0}
else:
    v1, v2 = decide("H1"), decide("H2")
    OUT["verdict"] = {"H1": v1, "H2": v2, "k_pass": int(v1.startswith("SUPPORTED")) + int(v2.startswith("SUPPORTED"))}
log("first test", OUT["first_test"], "VERDICT", OUT["verdict"])
DS = OUT["descriptive"]
ML = day_demean(R2, D, L500 & fin)
DS["absolute_vs_L500"] = {nm: {w: {k: V(M[nm] & INW[w], ML).get(k) for k in ("n", "raw_mean", "raw_median", "up", "mkt_mean", "block_bound", "years_sign")}
                               for w in ("MINE", "VERIFY", "HOLDOUT")} for nm in ("arm", "noreclaim", "otherT")}
X1f = delta(M["arm_full"], M["otherT_full"], kcell)
DS["H1_full_universe"] = {w: {k: V(M["arm_full"] & INW[w], X1f).get(k) for k in ("n", "days", "tickers", "raw_mean", "mkt_mean", "block_bound", "years_sign", "verdict")} for w in ("MINE", "VERIFY", "POOLED", "HOLDOUT")}
FH = {}
for k in (5, 10, 20):
    hk = np.full(n, np.nan); j = np.flatnonzero(L500 & (idx + k + 1 < bk.ends_of)); e = bk.o[j + 1] * (1 + S); hk[j] = (bk.c[j + k] / e - 1 - S) * 100
    Mk = day_demean(hk, D, L500 & np.isfinite(hk))
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        FH.setdefault(w, {})[f"h{k}"] = {nm: {"raw": simple(M[nm] & INW[w], hk), "vs_L500": simple(M[nm] & INW[w], Mk)["mean"]} for nm in ("arm", "noreclaim", "otherT")}
DS["fixed_horizon"] = FH
DS["bands"] = {w: {nm: simple(M["arm"] & INW[w] & (bk.band == b), X1) for b, nm in enumerate(("<21", "21-89", ">=89"))} for w in ("MINE", "VERIFY", "HOLDOUT")}
yy = D.astype("U4"); m = M["arm"] & np.isfinite(X1)
DS["years_H1"] = {y: r3(v) for y, v in pd.Series(X1[m]).groupby(yy[m]).mean().items()}
m2 = M["arm"] & np.isfinite(X2); DS["years_H2"] = {y: r3(v) for y, v in pd.Series(X2[m2]).groupby(yy[m2]).mean().items()}
top = pd.Series(TZ[M["arm"] & INW["POOLED"]]).value_counts().index[:6]
DS["T_code"] = {w: {c: simple(M["arm"] & INW[w] & (TZ == c), X1) for c in top} for w in ("POOLED", "HOLDOUT")}
SP = pd.read_parquet(f"{RO}/earn_e123_v1/data/spy_1d.parquet").assign(d=lambda x: x.d.astype(str)).set_index("d")
above = pd.Series((SP.close > SP.close.rolling(200, min_periods=200).mean()).reindex(D).to_numpy())
abv = above.eq(True).to_numpy(); bel = above.eq(False).to_numpy()
DS["spy_regime"] = {w: {"above200": simple(M["arm"] & INW[w] & abv, X1), "below200": simple(M["arm"] & INW[w] & bel, X1)} for w in ("POOLED", "HOLDOUT")}
for k in ("absolute_vs_L500", "H1_full_universe", "fixed_horizon", "bands", "years_H1", "years_H2", "T_code", "spy_regime"):
    log(k, json.dumps(DS[k], ensure_ascii=False, default=str))
OUT["secs"] = round(time.time() - t0)
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("done")
