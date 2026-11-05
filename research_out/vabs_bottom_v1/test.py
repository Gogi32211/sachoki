"""VABS_BOTTOM_V1 — the sealed test (spec.json / SPEC.md). Needs data/vabs_ctx.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/vabs_bottom_v1/test.py <seal16>"""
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

F = pd.read_parquet(f"{H}/data/vabs_ctx.parquet"); r = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.astype(str).to_numpy())
log("join", int((r >= 0).sum()), "of", len(F)); F = F[r >= 0]; r = r[r >= 0]
X = {}
for k in ("ns", "nd", "wp_up", "wp_dn", "rev"):
    a = np.zeros(n, bool); a[r] = F[k].to_numpy(bool); X[k] = a
same1 = np.r_[False, tk[1:] == tk[:-1]]


def prev(m, k=1):
    out = m.copy()
    for _ in range(k):
        out = np.r_[False, out[:-1]] & same1
    return out


WP2 = X["wp_up"] | prev(X["wp_up"])                                              # WP↑ on bar t or t-1 (same ticker)
SEQ = prev(X["nd"], 2) & prev(X["wp_up"]) & X["nd"]                              # ND[t-2] · WP↑[t-1] · ND[t]
REV3 = X["rev"] | prev(X["rev"]) | prev(X["rev"], 2)
log("eligible", int(EL.sum()), {k: int((v & EL).sum()) for k, v in {**X, "SEQ": SEQ, "SEQ&REV3": SEQ & REV3}.items()})


def cooldown(m, gap=20):
    rows = np.flatnonzero(m); keep = np.zeros(n, bool); last_t, last_i = None, -10**9
    for i in rows:
        if tk[i] != last_t or i - last_i > gap:
            keep[i] = True; last_t, last_i = tk[i], i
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
    arm = cooldown(arm & EL); ctrl = ctrl & EL
    pc = pc_of(arm, ctrl); has = np.isfinite(pc)
    rec = {w: {"PC": stats(arm & W[w], pc), "arm_A2": stats(arm & W[w]), "ctrl_A2": stats(ctrl & W[w])} for w in ("MINE", "VERIFY", "HOLDOUT")}
    mm = arm & MV & has
    rec["coverage"] = round(float(mm.sum() / max((arm & MV).sum(), 1)), 4)
    rec["MINE+VERIFY"] = verdict_v2(pc[mm], D[mm], tk[mm], ALPHA, mine_sign=np.sign(rec["MINE"]["PC"]["mean"] or 0), side=+1) if mm.sum() > 5 else {"verdict": "NULL", "n": int(mm.sum())}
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
R["H1_NS_BOTTOM"] = hyp("H1_NS_BOTTOM", X["rev"] & X["ns"], X["rev"] & ~X["ns"])
R["H2_ND_BOTTOM"] = hyp("H2_ND_BOTTOM", X["rev"] & X["nd"], X["rev"] & ~X["nd"])
R["H3_NS_WP"] = hyp("H3_NS_WP", X["rev"] & X["ns"] & WP2, X["rev"] & X["ns"] & ~WP2)
R["H4_ND_WP"] = hyp("H4_ND_WP", X["rev"] & X["nd"] & WP2, X["rev"] & X["nd"] & ~WP2)
R["H5_SEQ"] = hyp("H5_SEQ", SEQ, ~SEQ)
R["H6_SEQ_BOTTOM"] = hyp("H6_SEQ_BOTTOM", SEQ & REV3, REV3 & ~SEQ)

DS = {}
EXACT = SEQ & prev(X["wp_dn"], 2) & X["wp_dn"]                                   # the screenshot: ND+WP↓ · WP↑ · ND+WP↓
for nm, a, c in (("SEQ exact (WP↓ on both ND bars)", EXACT, ~EXACT), ("SEQ exact at bottom", EXACT & REV3, REV3 & ~EXACT),
                 ("ND opposite side at bottom (veto read)", X["rev"] & X["nd"], X["rev"] & ~X["nd"])):
    a2 = cooldown(a & EL); pc = pc_of(a2, c)
    DS[nm] = {w: {"PC": stats(a2 & W[w], pc), "arm_A2": stats(a2 & W[w])} for w in ("MINE", "VERIFY", "HOLDOUT")}
    log("desc", nm, DS[nm])
for nm, m in (("rev own", X["rev"]), ("ns own", X["ns"]), ("nd own", X["nd"]), ("all eligible", np.ones(n, bool))):
    DS[nm] = {w: stats(m & EL & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
    log("desc", nm, DS[nm])
R["descriptive"] = DS
R["k_pass"] = sum(R[h]["verdict"] == "SUPPORTED" for h in R if h.startswith("H"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h: R[h]["verdict"] for h in R if h.startswith("H")})
