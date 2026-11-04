"""WICK_SEQ3_V1 — the sealed test (spec.json / SPEC.md). Needs data/seq.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/wick_seq3_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                              # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 2; HO = WIN["HOLDOUT_descriptive"]
bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2
EL = bk.ok & np.isfinite(A2)
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}; W["HOLDOUT"] = bk.in_window(idx, *HO); MV = W["MINE"] | W["VERIFY"]


def load(path, cols):
    F = pd.read_parquet(path); r = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.astype(str).to_numpy())
    log(os.path.basename(path), len(F), "on frame", round(float((r >= 0).mean()), 4))
    F = F[r >= 0]; r = r[r >= 0]; out = {}
    for k in cols:
        a = np.zeros(n, F[k].dtype if k == "up5" else bool); a[r] = F[k].to_numpy(); out[k] = a
    return out


X = load(f"{H}/data/seq.parquet", ("wp_up", "wp_dn", "udu", "dud", "udu_wc", "up5"))
C = load(f"{RO}/wick_wp_ctx_v1/data/ctx.parquet", ("rev", "flat", "retest"))
log("eligible", int(EL.sum()), {k: int((v.astype(bool) & EL).sum()) for k, v in X.items()})


def cooldown(m, gap=20):
    rows = np.flatnonzero(m); keep = np.zeros(n, bool); last_t, last_i = None, -10**9
    for r in rows:
        if tk[r] != last_t or r - last_i > gap:
            keep[r] = True; last_t, last_i = tk[r], r
    return keep


def pc_of(arm, ctrl):
    c = EL & ctrl & ~arm
    cm = pd.Series(A2[c]).groupby(D[c]).mean()
    out = np.full(n, np.nan); ar = np.flatnonzero(arm)
    out[ar] = A2[ar] - cm.reindex(D[ar]).to_numpy()
    return out


def stats(m, x=None):
    x = A2[m] if x is None else x[m]; x = x[np.isfinite(x)]
    return {"n": int(len(x)), "mean": round(float(np.mean(x)), 3) if len(x) else None, "median": round(float(np.median(x)), 3) if len(x) else None}


def arm_report(name, raw, ctrl, side):
    raw = raw & EL
    m = cooldown(raw); pc = pc_of(raw, ctrl)
    rec = {w: {"A2": stats(m & W[w]), "PC": stats(m & W[w], pc)} for w in ("MINE", "VERIFY", "HOLDOUT")}
    mm = m & MV
    rec["MINE+VERIFY"] = verdict_v2(A2[mm], D[mm], tk[mm], ALPHA, mine_sign=np.sign(rec["MINE"]["A2"]["mean"] or 0), side=side)
    rec["MINE+VERIFY_PC"] = stats(mm, pc)
    fp = mm & np.isfinite(pc)
    rec["MINE+VERIFY_PC_verdict"] = verdict_v2(pc[fp], D[fp], tk[fp], ALPHA, side=side)
    mP = rec["MINE"]["PC"]["mean"]
    stop = mP is None or side * mP < 0.25
    rec["first_test"] = {"MINE_PC": mP, "MINE_A2": rec["MINE"]["A2"]["mean"], "STOP": bool(stop)}
    v = rec["MINE+VERIFY"]["verdict"]
    if v == "SUPPORTED" and side * (rec["VERIFY"]["A2"]["mean"] or 0) <= 0:
        v = "NULL"
    pok = (side * (rec["MINE+VERIFY_PC"]["mean"] or 0) >= 0.25 and side * (rec["MINE"]["PC"]["mean"] or 0) > 0 and side * (rec["VERIFY"]["PC"]["mean"] or 0) > 0)
    rec["pc_condition"] = bool(pok)
    rec["verdict"] = "STOP" if stop else (v if (v == "NULL" or pok) else "SINGLE_ONLY")
    rec["bands"] = {b: {"A2": stats(mm & (bk.band == j)), "PC": stats(mm & (bk.band == j), pc)} for j, b in enumerate(("<21", "21-89", ">=89"))}
    log(name, {w: rec[w] for w in ("MINE", "VERIFY", "HOLDOUT")})
    log(name, rec["MINE+VERIFY"], "PC", rec["MINE+VERIFY_PC"], "→", rec["verdict"], "first", rec["first_test"])
    return rec


R = {"seal": SEAL}
R["H1_UDU"] = arm_report("H1_UDU", X["udu"], X["wp_up"], +1)
R["H2_DUD"] = arm_report("H2_DUD", X["dud"], X["wp_dn"], -1)

DS = {}
def desc(name, raw, ctrl=None):
    m = cooldown(raw & EL); pc = pc_of(raw & EL, ctrl) if ctrl is not None else None
    DS[name] = {w: ({"A2": stats(m & W[w]), "PC": stats(m & W[w], pc)} if pc is not None else {"A2": stats(m & W[w])}) for w in ("MINE", "VERIFY", "HOLDOUT")}
    log("desc", name, DS[name])
desc("single WP↑", X["wp_up"]); desc("single WP↓", X["wp_dn"])
for c in ("rev", "flat", "retest"):
    desc(f"udu & {c} (PC vs WP↑ & {c})", X["udu"] & C[c], X["wp_up"] & C[c])
for k, lab in ((1, "up5 == 1"), (2, "up5 == 2"), (3, "up5 >= 3")):
    msk = (X["up5"] == k) if k < 3 else (X["up5"] >= 3)
    desc(lab, X["wp_up"] & msk)
desc("udu then WC↑ next bar (PC vs WC-day single WP↑)", X["udu_wc"], X["wp_up"])
R["descriptive"] = DS
R["k_pass"] = sum(R[h]["verdict"] == "SUPPORTED" for h in ("H1_UDU", "H2_DUD"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h: R[h]["verdict"] for h in ("H1_UDU", "H2_DUD")})
