"""FURIE_X4_V1 — the sealed test (spec.json / SPEC.md). Needs data/furie4.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/furie_x4_v1/test.py <seal16>"""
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
log("frame", n)
F = pd.read_parquet(f"{H}/data/furie4.parquet")
row = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.to_numpy())
log("furie rows", len(F), "on frame", round(float((row >= 0).mean()), 4))
F = F[row >= 0]; row = row[row >= 0]
DIR = np.full(n, "", object); DIR[row] = F.dir.astype(str).to_numpy()
HI = np.full(n, -1, np.int8); HI[row] = F.hi.to_numpy(); LO = np.full(n, -1, np.int8); LO[row] = F.lo.to_numpy()
Z = {N: np.full(n, np.nan, np.float32) for N in (12, 32, 64, 128)}
for N in Z:
    Z[N][row] = F[f"z{N}"].to_numpy()
del F
HAS = HI >= 0
EL = bk.ok & np.isfinite(A2) & HAS & (tk != "AMD")
log("eligible", int(EL.sum()))
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}; W["HOLDOUT"] = bk.in_window(idx, *HO); MV = W["MINE"] | W["VERIFY"]
T128 = np.array([s[3] if s else "" for s in DIR], object)


def cooldown(m, gap=20):
    rows = np.flatnonzero(m); keep = np.zeros(n, bool); last_t, last_i = None, -10**9
    for r in rows:
        if tk[r] != last_t or r - last_i > gap:
            keep[r] = True; last_t, last_i = tk[r], r
    return keep


def trend_adj(arm):
    """A2 − same-date same-128-arrow mean of eligible NON-arm bars."""
    ctrl = EL & ~arm
    key = pd.MultiIndex.from_arrays([D[ctrl], T128[ctrl]])
    cm = pd.Series(A2[ctrl]).groupby(key).mean()
    ta = np.full(n, np.nan); ar = np.flatnonzero(arm)
    ta[ar] = A2[ar] - cm.reindex(pd.MultiIndex.from_arrays([D[ar], T128[ar]])).to_numpy()
    return ta


def stats(m, x=None):
    x = A2[m] if x is None else x[m]; x = x[np.isfinite(x)]
    return {"n": int(len(x)), "mean": round(float(np.mean(x)), 3) if len(x) else None, "median": round(float(np.median(x)), 3) if len(x) else None,
            "win": round(float((bk.R2[m] > 0).mean() * 100), 1) if m.any() else None}


def arm_report(name, raw, side):
    m = cooldown(raw & EL)
    ta = trend_adj(raw & EL)
    rec = {w: {"A2": stats(m & W[w]), "TA": stats(m & W[w], ta)} for w in ("MINE", "VERIFY", "HOLDOUT")}
    mm = m & MV
    rec["MINE+VERIFY"] = verdict_v2(A2[mm], D[mm], tk[mm], ALPHA, mine_sign=np.sign(rec["MINE"]["A2"]["mean"] or 0), side=side)
    rec["MINE+VERIFY_TA"] = stats(mm, ta)
    rec["MINE+VERIFY_TA_verdict"] = verdict_v2(ta[mm & np.isfinite(ta)], D[mm & np.isfinite(ta)], tk[mm & np.isfinite(ta)], ALPHA, side=side)
    mA, mT = rec["MINE"]["A2"]["mean"], rec["MINE"]["TA"]["mean"]
    stop = (mA is None or side * mA < 0.25 or mT is None or side * mT < 0)
    rec["first_test"] = {"MINE_A2": mA, "MINE_TA": mT, "STOP": bool(stop)}
    v = rec["MINE+VERIFY"]["verdict"]
    vA = rec["VERIFY"]["A2"]["mean"] or 0
    if v == "SUPPORTED" and side * vA <= 0:
        v = "NULL"
    tok = (side * (rec["MINE+VERIFY_TA"]["mean"] or 0) >= 0.25 and side * (rec["MINE"]["TA"]["mean"] or 0) > 0 and side * (rec["VERIFY"]["TA"]["mean"] or 0) > 0)
    rec["trend_condition"] = bool(tok)
    rec["verdict"] = "STOP" if stop else (v if (v == "NULL" or tok) else "TREND_ONLY")
    rec["bands"] = {b: {"A2": stats(mm & (bk.band == k)), "TA": stats(mm & (bk.band == k), ta)} for k, b in enumerate(("<21", "21-89", ">=89"))}
    log(name, {w: rec[w] for w in ("MINE", "VERIFY", "HOLDOUT")})
    log(name, rec["MINE+VERIFY"], "TA", rec["MINE+VERIFY_TA"], "→", rec["verdict"], "first", rec["first_test"])
    return rec


R = {"seal": SEAL, "universe_eligible": int(EL.sum())}
R["H1_X3_UP"] = arm_report("H1_X3_UP", HI >= 3, +1)
R["H2_UUDD"] = arm_report("H2_UUDD", DIR == "↑↑↓↓", -1)

DS = {}
def desc(name, raw):
    m = cooldown(raw & EL); ta = trend_adj(raw & EL)
    DS[name] = {w: {"A2": stats(m & W[w]), "TA": stats(m & W[w], ta)} for w in ("MINE", "VERIFY", "HOLDOUT")}
    log("desc", name, DS[name])
desc("⇈2", HI == 2); desc("⇊2", LO == 2); desc("⇊3+", LO >= 3)
desc("↓↓↑↑", DIR == "↓↓↑↑"); desc("12↓ 128↑", np.array([s[:1] == "↓" for s in DIR]) & (T128 == "↑"))
desc("↑↑↑↑", DIR == "↑↑↑↑"); desc("↓↓↓↓", DIR == "↓↓↓↓")
for N in (12, 32, 64, 128):
    desc(f"z{N}<=-2", Z[N] <= -2); desc(f"z{N}>=+2", Z[N] >= 2)
AMD = bk.ok & np.isfinite(A2) & HAS & (tk == "AMD")
DS["AMD_reference"] = {k: {w: stats(cooldown(AMD & r) & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")} for k, r in (("⇈3+", HI >= 3), ("↑↑↓↓", DIR == "↑↑↓↓"))}
log("AMD", DS["AMD_reference"])
R["descriptive"] = DS
R["k_pass"] = sum(R[h]["verdict"] == "SUPPORTED" for h in ("H1_X3_UP", "H2_UUDD"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h: R[h]["verdict"] for h in ("H1_X3_UP", "H2_UUDD")})
