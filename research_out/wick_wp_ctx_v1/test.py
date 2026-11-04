"""WICK_WP_CTX_V1 — the sealed test (spec.json / SPEC.md). Needs data/ctx.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/wick_wp_ctx_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                              # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 6; HO = WIN["HOLDOUT_descriptive"]
bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2
EL = bk.ok & np.isfinite(A2)
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}; W["HOLDOUT"] = bk.in_window(idx, *HO); MV = W["MINE"] | W["VERIFY"]


def load(path, cols):
    F = pd.read_parquet(path); r = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.astype(str).to_numpy()); F = F[r >= 0]; r = r[r >= 0]
    out = {}
    for k in cols:
        a = np.zeros(n, bool); a[r] = F[k].to_numpy(bool); out[k] = a
    return out


X = load(f"{H}/data/ctx.parquet", ("wp_up", "rev", "flat", "retest"))
WC = load(f"{RO}/wick_wp_wc_v1/data/wick.parquet", ("wc_up",))["wc_up"]
prev = np.r_[False, X["wp_up"][:-1]] & np.r_[False, tk[1:] == tk[:-1]]
WPN = X["wp_up"] | prev                                                          # WP↑ on the bar or the bar before (same ticker)
FI = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet")
SET = {}
for nm in ("🧊Coil-Floor", "Zone-Retest", "Washout"):
    g = FI[FI.setup == nm]; r = bk.rows_of("sym", g.ticker.to_numpy(), g.d.astype(str).to_numpy()); r = np.unique(r[r >= 0])
    a = np.zeros(n, bool); a[r] = True; SET[nm] = a
log("eligible", int(EL.sum()), {k: int((v & EL).sum()) for k, v in {**X, **SET}.items()})


def cooldown(m, gap=20):
    rows = np.flatnonzero(m); keep = np.zeros(n, bool); last_t, last_i = None, -10**9
    for r in rows:
        if tk[r] != last_t or r - last_i > gap:
            keep[r] = True; last_t, last_i = tk[r], r
    return keep


def pc_of(arm, ctrl):
    c = EL & ctrl
    cm = pd.Series(A2[c]).groupby(D[c]).mean()
    out = np.full(n, np.nan); ar = np.flatnonzero(arm)
    out[ar] = A2[ar] - cm.reindex(D[ar]).to_numpy()
    return out


def stats(m, x=None):
    x = A2[m] if x is None else x[m]; x = x[np.isfinite(x)]
    return {"n": int(len(x)), "mean": round(float(np.mean(x)), 3) if len(x) else None, "median": round(float(np.median(x)), 3) if len(x) else None}


def hyp(name, arm, ctrl):
    arm = arm & EL; ctrl = ctrl & EL
    pc = pc_of(arm, ctrl); has = np.isfinite(pc)
    rec = {w: {"PC": stats(arm & W[w], pc), "arm_A2": stats(arm & W[w]), "ctrl_A2": stats(ctrl & W[w])} for w in ("MINE", "VERIFY", "HOLDOUT")}
    mm = arm & MV & has
    rec["coverage"] = round(float(mm.sum() / max((arm & MV).sum(), 1)), 4)
    rec["MINE+VERIFY"] = verdict_v2(pc[mm], D[mm], tk[mm], ALPHA, mine_sign=np.sign(rec["MINE"]["PC"]["mean"] or 0), side=+1)
    mP = rec["MINE"]["PC"]["mean"]; stop = mP is None or mP < 0.25
    rec["first_test"] = {"MINE_PC": mP, "STOP": bool(stop)}
    v = rec["MINE+VERIFY"]["verdict"]
    if v == "SUPPORTED" and (rec["VERIFY"]["PC"]["mean"] or 0) <= 0:
        v = "NULL"
    rec["verdict"] = "STOP" if stop else v
    rec["bands"] = {b: stats(mm & (bk.band == k), pc) for k, b in enumerate(("<21", "21-89", ">=89"))}
    log(name, {w: rec[w] for w in ("MINE", "VERIFY", "HOLDOUT")}); log(name, rec["MINE+VERIFY"], "cov", rec["coverage"], "→", rec["verdict"])
    return rec


R = {"seal": SEAL}
R["H1_COIL_WP"] = hyp("H1_COIL_WP", SET["🧊Coil-Floor"] & WPN, SET["🧊Coil-Floor"] & ~WPN)
R["H2_ZRT_WP"] = hyp("H2_ZRT_WP", SET["Zone-Retest"] & WPN, SET["Zone-Retest"] & ~WPN)
R["H3_WASH_WP"] = hyp("H3_WASH_WP", SET["Washout"] & WPN, SET["Washout"] & ~WPN)
R["H4_REV_WP"] = hyp("H4_REV_WP", cooldown(X["rev"] & X["wp_up"] & EL), X["rev"] & ~X["wp_up"])
R["H5_FLAT_WP"] = hyp("H5_FLAT_WP", cooldown(X["flat"] & X["wp_up"] & EL), X["flat"] & ~X["wp_up"])
R["H6_RETEST_WP"] = hyp("H6_RETEST_WP", cooldown(X["retest"] & X["wp_up"] & EL), X["retest"] & ~X["wp_up"])

DS = {}
for nm, ctx in (("Coil-Floor", SET["🧊Coil-Floor"]), ("Zone-Retest", SET["Zone-Retest"]), ("Washout", SET["Washout"]),
                ("rev", X["rev"]), ("flat", X["flat"]), ("retest", X["retest"])):
    wc_n = (WC | (np.r_[False, WC[:-1]] & np.r_[False, tk[1:] == tk[:-1]]))
    a = ctx & wc_n & EL; c = ctx & ~wc_n & EL; pc = pc_of(a, c)
    DS[f"{nm}+WC↑"] = {w: {"PC": stats(a & W[w], pc), "arm_A2": stats(a & W[w])} for w in ("MINE", "VERIFY", "HOLDOUT")}
    DS[f"{nm} own"] = {w: stats(ctx & EL & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
    log("desc", nm, DS[f"{nm}+WC↑"], DS[f"{nm} own"])
R["descriptive"] = DS
R["k_pass"] = sum(R[h]["verdict"] == "SUPPORTED" for h in R if h.startswith("H"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h: R[h]["verdict"] for h in R if h.startswith("H")})
