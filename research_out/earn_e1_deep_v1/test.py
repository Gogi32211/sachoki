"""EARN_E1_DEEP_V1 — the sealed test. usage: backend/.venv/bin/python research_out/earn_e1_deep_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v3, day_bound  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]; ALPHA = 0.05 / 4; CUT = 2.95; BAR = 0.19
X = pd.read_parquet(f"{H}/data/events.parquet"); SH = pd.read_parquet(f"{H}/data/shocks.parquet")
E1 = X[X.ar >= CUT].reset_index(drop=True)
m13 = E1[(E1.d >= "2013-01-02") & (E1.d <= "2018-12-31")]
P33, P67 = float(np.quantile(m13.dvr, 1 / 3)), float(np.quantile(m13.dvr, 2 / 3))
log("E1 events", len(E1), "dvr cuts from 2013-18 E1 variables", round(P33, 4), round(P67, 4))          # frozen before outcomes
bk = Book21(first="2004-01-02", last="2026-10-28"); M = bk.market_excess(); R2 = bk.R2
r = E1.r.to_numpy()
E1["M"] = M[r]; E1["R2"] = R2[r]
for w, (lo, hi) in ((k, W[k]) for k in ("FRESH", "VERIFY", "HOLDOUT")):
    E1[w] = bk.in_window(r, lo, hi)
E1 = E1[np.isfinite(E1.M)].reset_index(drop=True)
E1["liq"] = np.where(E1.dvr <= P33, "LOW", np.where(E1.dvr >= P67, "HIGH", "MID"))
E1["rep"] = np.where(E1.prev_ar.isna(), "unknown", np.where(E1.prev_ar >= CUT, "REPEAT", "FIRST"))
log("book; E1 with outcome", len(E1), {w: int(E1[w].sum()) for w in ("FRESH", "VERIFY", "HOLDOUT")})


def bound2(a, b, side=+1, block=True, mb=20, nb=5000, seed=20261124):
    days = np.unique(np.r_[a.d.to_numpy(), b.d.to_numpy()]); N = len(days); sw = []
    for x in (a, b):
        ix = np.searchsorted(days, x.d.to_numpy()); sw.append((np.bincount(ix, x.M.to_numpy(), N), np.bincount(ix, None, N).astype(float)))
    rng = np.random.default_rng(seed); out = np.empty(nb)
    for k in range(nb):
        if block:
            idx = np.empty(N, np.int64); i = 0
            while i < N:
                st = rng.integers(N); L = rng.geometric(1 / mb); kk = min(L, N - i); idx[i:i + kk] = (st + np.arange(kk)) % N; i += kk
        else:
            idx = rng.integers(0, N, N)
        m = [s[idx].sum() / max(w_[idx].sum(), 1e-9) for s, w_ in sw]; out[k] = m[0] - m[1]
    return float(np.percentile(out, 100 * ALPHA if side > 0 else 100 * (1 - ALPHA)))


def contrast(a, b, verify=None):
    mean = float(a.M.mean() - b.M.mean()); bb = bound2(a, b); db = bound2(a, b, block=False)
    ya = a.groupby(a.d.str[:4]).M.mean() - b.groupby(b.d.str[:4]).M.mean()
    ok_n = min(a.d.nunique(), b.d.nunique()) >= 200 and min(a.tk.nunique(), b.tk.nunique()) >= 100
    v_ok = True if verify is None else verify > 0
    v = "SUPPORTED" if (mean >= BAR and bb > 0 and ok_n and v_ok) else ("WEAK" if mean >= BAR / 2 and db > 0 else "NULL")
    return {"delta": round(mean, 3), "arm_M": [round(float(a.M.mean()), 3), round(float(b.M.mean()), 3)], "arm_raw": [round(float(a.R2.mean()), 3), round(float(b.R2.mean()), 3)],
            "n": [len(a), len(b)], "days": [int(a.d.nunique()), int(b.d.nunique())], "tickers": [int(a.tk.nunique()), int(b.tk.nunique())],
            "block_bound": round(bb, 3), "day_bound": round(db, 3), "years_pos": f"{int((ya > 0).sum())}/{int(ya.notna().sum())}",
            "VERIFY_delta": None if verify is None else round(verify, 3), "verdict": v}


def vdelta(a, b):
    return float(a.M.mean() - b.M.mean()) if len(a) and len(b) else np.nan


RES = {"seal": SEAL, "cuts": {"dvr_p33": P33, "dvr_p67": P67}, "tests": {}}
F = E1[E1.FRESH]; V = E1[E1.VERIFY]; HO = E1[E1.HOLDOUT]
h1 = verdict_v3(F.R2.to_numpy(), F.M.to_numpy(), F.d.to_numpy(), F.tk.to_numpy(), ALPHA)
RES["tests"]["H1_E1_2004_12"] = h1; STOP = h1["mkt_mean"] < BAR
RES["first_test"] = {"H1_FRESH_M": h1["mkt_mean"], "STOP": bool(STOP)}
log("H1", json.dumps({k: h1[k] for k in ("n", "days", "tickers", "raw_mean", "raw_median", "mkt_mean", "mkt_median", "block_bound", "years_sign", "verdict")}))
if not STOP:
    RES["tests"]["H2_AMC_minus_BMO"] = contrast(F[F.sess == "AMC"], F[F.sess == "BMO"])
    RES["tests"]["H3_LOWLIQ_minus_HIGHLIQ"] = contrast(F[F.liq == "LOW"], F[F.liq == "HIGH"], vdelta(V[V.liq == "LOW"], V[V.liq == "HIGH"]))
    RES["tests"]["H4_REPEAT_minus_FIRST"] = contrast(F[F.rep == "REPEAT"], F[F.rep == "FIRST"], vdelta(V[V.rep == "REPEAT"], V[V.rep == "FIRST"]))
    for k in ("H2_AMC_minus_BMO", "H3_LOWLIQ_minus_HIGHLIQ", "H4_REPEAT_minus_FIRST"):
        log(k, json.dumps(RES["tests"][k]))
else:
    log("FIRST TEST STOP — H2-H4 not computed")

# ---------------- descriptive (never deciding)
def cell(Y):
    if len(Y) < 20:
        return {"n": int(len(Y))}
    return {"n": int(len(Y)), "days": int(Y.d.nunique()), "M": round(float(Y.M.mean()), 3), "M_med": round(float(Y.M.median()), 3),
            "raw": round(float(Y.R2.mean()), 3), "raw_med": round(float(Y.R2.median()), 3), "up": round(float((Y.R2 > 0).mean() * 100), 1),
            "day_bound90": round(float(day_bound(Y.M.to_numpy(), Y.d.to_numpy(), 0.05, +1)), 3)}


D_ = {}
for w, Y in (("FRESH", F), ("VERIFY", V), ("HOLDOUT", HO)):
    top = Y.groupby("tk").M.sum().sort_values(ascending=False).index[:20]
    D_[w] = {"all": cell(Y), "drop_top20": cell(Y[~Y.tk.isin(top)]),
             "band": {str(b): cell(Y[Y.band == b]) for b in (0, 1, 2)},
             "sess": {s: cell(Y[Y.sess == s]) for s in ("AMC", "BMO")},
             "liq": {s: cell(Y[Y.liq == s]) for s in ("LOW", "MID", "HIGH")},
             "rep": {s: cell(Y[Y.rep == s]) for s in ("REPEAT", "FIRST", "unknown")},
             "ar": {lab: cell(Y[(Y.ar >= lo) & (Y.ar < hi)]) for lab, lo, hi in (("2.95-4", 2.95, 4), ("4-6", 4, 6), (">=6", 6, 99))},
             "year": {y: cell(g) for y, g in Y.groupby(Y.d.str[:4])}}
sr = SH.r.to_numpy(); SH["M"] = M[sr]; SH["R2"] = R2[sr]; SH = SH[np.isfinite(SH.M)]
for w in ("FRESH", "VERIFY", "HOLDOUT"):
    D_[w]["shock_no_report"] = cell(SH[bk.in_window(SH.r.to_numpy(), *W[w])])
RES["descriptive"] = D_
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for w in ("FRESH", "VERIFY", "HOLDOUT"):
    d = D_[w]; print(f"\n== {w}: all {d['all']}\n   drop_top20 {d['drop_top20']}\n   shock (no report) {d['shock_no_report']}")
    for g in ("band", "sess", "liq", "rep", "ar"):
        print(f"   {g}: " + " | ".join(f"{k} M {v.get('M')} med {v.get('M_med')} n {v['n']}" for k, v in d[g].items()))
    print("   year: " + " ".join(f"{k}:{v.get('M')}" for k, v in d["year"].items()))
log("done")
