"""FURIE_EMA_X_V1 — the sealed test (spec.json / SPEC.md). Needs data/cross.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/furie_ema_x_v1/test.py <seal16>"""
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
F = pd.read_parquet(f"{H}/data/cross.parquet")
row = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.astype(str).to_numpy())
log("cross rows", len(F), "on frame", round(float((row >= 0).mean()), 4))
F = F[row >= 0]; row = row[row >= 0]
X = {}
for c in F.columns:
    if c.startswith(("fx_", "px_", "ff_", "ok_")):
        a = np.zeros(n, bool); a[row] = F[c].to_numpy(bool); X[c] = a
del F
BASE = bk.ok & np.isfinite(A2)
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}; W["HOLDOUT"] = bk.in_window(idx, *HO); MV = W["MINE"] | W["VERIFY"]


def lag(a, k):
    """a[t−k] on the same ticker."""
    out = np.zeros(n, bool)
    out[k:] = a[:-k] & (tk[k:] == tk[:-k])
    return out


def recent(a, k=5):
    """a on the bar or any of the k bars before (same ticker)."""
    m = a.copy()
    for j in range(1, k + 1):
        m |= lag(a, j)
    return m


def cooldown(m, gap=20):
    rows = np.flatnonzero(m); keep = np.zeros(n, bool); last_t, last_i = None, -10**9
    for r in rows:
        if tk[r] != last_t or r - last_i > gap:
            keep[r] = True; last_t, last_i = tk[r], r
    return keep


def pc_of(arm, ctrl):
    c = BASE & ctrl & ~arm
    cm = pd.Series(A2[c]).groupby(D[c]).mean()
    out = np.full(n, np.nan); ar = np.flatnonzero(arm)
    out[ar] = A2[ar] - cm.reindex(D[ar]).to_numpy()
    return out


def stats(m, x=None):
    x = A2[m] if x is None else x[m]; x = x[np.isfinite(x)]
    return {"n": int(len(x)), "mean": round(float(np.mean(x)), 3) if len(x) else None, "median": round(float(np.median(x)), 3) if len(x) else None}


def years(m):
    y = pd.Series(A2[m]).groupby(pd.Series(D[m]).str[:4]).mean()
    return {k: round(float(v), 2) for k, v in y.items()}


def arm_report(name, N, k, d, side):
    raw = X[f"fx_{d}_{N}"] & BASE
    pxr = X[f"px_{d}_{k}"]
    m = cooldown(raw)
    pc = pc_of(raw, pxr)
    ov = float(recent(pxr)[m & MV].mean()) if (m & MV).any() else None
    rec = {w: {"A2": stats(m & W[w]), "PC": stats(m & W[w], pc)} for w in ("MINE", "VERIFY", "HOLDOUT")}
    mm = m & MV
    rec["MINE+VERIFY"] = verdict_v2(A2[mm], D[mm], tk[mm], ALPHA, mine_sign=np.sign(rec["MINE"]["A2"]["mean"] or 0), side=side)
    rec["MINE+VERIFY_PC"] = stats(mm, pc)
    fp = mm & np.isfinite(pc)
    rec["MINE+VERIFY_PC_verdict"] = verdict_v2(pc[fp], D[fp], tk[fp], ALPHA, side=side)
    mP = rec["MINE"]["PC"]["mean"]
    stop = ov is None or ov > 0.80 or mP is None or side * mP < 0.25
    rec["first_test"] = {"OVERLAP": round(ov, 3) if ov is not None else None, "MINE_PC": mP, "MINE_A2": rec["MINE"]["A2"]["mean"], "STOP": bool(stop)}
    v = rec["MINE+VERIFY"]["verdict"]
    if v == "SUPPORTED" and side * (rec["VERIFY"]["A2"]["mean"] or 0) <= 0:
        v = "NULL"
    pok = (side * (rec["MINE+VERIFY_PC"]["mean"] or 0) >= 0.25 and side * (rec["MINE"]["PC"]["mean"] or 0) > 0 and side * (rec["VERIFY"]["PC"]["mean"] or 0) > 0)
    rec["pc_condition"] = bool(pok)
    rec["verdict"] = "STOP" if stop else (v if (v == "NULL" or pok) else "CROSS_ONLY")
    rec["bands"] = {b: {"A2": stats(mm & (bk.band == j)), "PC": stats(mm & (bk.band == j), pc)} for j, b in enumerate(("<21", "21-89", ">=89"))}
    rec["years"] = years(mm)
    log(name, {w: rec[w] for w in ("MINE", "VERIFY", "HOLDOUT")})
    log(name, rec["MINE+VERIFY"], "PC", rec["MINE+VERIFY_PC"], "→", rec["verdict"], "first", rec["first_test"])
    return rec


R = {"seal": SEAL}
HY = (("H1_X32_UP", 32, 20, "up", +1), ("H2_X32_DN", 32, 20, "dn", -1), ("H3_X64_UP", 64, 50, "up", +1),
      ("H4_X64_DN", 64, 50, "dn", -1), ("H5_X128_UP", 128, 200, "up", +1), ("H6_X128_DN", 128, 200, "dn", -1))
for h, N, k, d, s in HY:
    R[h] = arm_report(h, N, k, d, s)

DS = {}
for k in (20, 50, 200):
    for d in ("up", "dn"):
        m = cooldown(X[f"px_{d}_{k}"] & BASE)
        DS[f"price x EMA{k} {d}"] = {w: stats(m & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
for d in ("up", "dn"):
    m = cooldown(X[f"ff_{d}"] & BASE)
    DS[f"FURIE32 x FURIE128 {d}"] = {w: stats(m & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
DS["all eligible bars"] = {w: stats(BASE & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
for k_, v in DS.items():
    log("desc", k_, v)
R["descriptive"] = DS
R["k_pass"] = sum(R[h]["verdict"] == "SUPPORTED" for h, *_ in HY)
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h: R[h]["verdict"] for h, *_ in HY})
