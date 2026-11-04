"""WICK_WP_WC_V1 — the sealed test (spec.json / SPEC.md). Needs data/wick.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/wick_wp_wc_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, verdict_v2                                              # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 4; HO = WIN["HOLDOUT_descriptive"]
bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2
F = pd.read_parquet(f"{H}/data/wick.parquet")
row = bk.rows_of("ticker", F.ticker.to_numpy(), F.d.to_numpy())
log("wick rows", len(F), "on frame", round(float((row >= 0).mean()), 4))
F = F[row >= 0]; row = row[row >= 0]
flag = {}
for k in ("wp_up", "wp_dn", "wc_up", "wc_dn", "bo_up", "bo_dn", "wk2_strict"):
    a = np.zeros(n, bool); a[row] = F[k].to_numpy(bool); flag[k] = a
s = {}
for k in ("wk2", "wk2_pos", "wk2_col"):
    a = np.full(n, "", object); a[row] = F[k].astype(str).to_numpy(); s[k] = a
del F
EL = bk.ok & np.isfinite(A2)
log("eligible", int(EL.sum()), {k: int((v & EL).sum()) for k, v in flag.items()})
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}; W["HOLDOUT"] = bk.in_window(idx, *HO); MV = W["MINE"] | W["VERIFY"]


def cooldown(m, gap=20):
    rows = np.flatnonzero(m); keep = np.zeros(n, bool); last_t, last_i = None, -10**9
    for r in rows:
        if tk[r] != last_t or r - last_i > gap:
            keep[r] = True; last_t, last_i = tk[r], r
    return keep


def pc_of(arm, ctrl):
    """A2 − same-date mean of eligible control rows (not in the arm)."""
    c = EL & ctrl & ~arm
    cm = pd.Series(A2[c]).groupby(D[c]).mean()
    out = np.full(n, np.nan); ar = np.flatnonzero(arm)
    out[ar] = A2[ar] - cm.reindex(D[ar]).to_numpy()
    return out


def stats(m, x=None):
    x = A2[m] if x is None else x[m]; x = x[np.isfinite(x)]
    return {"n": int(len(x)), "mean": round(float(np.mean(x)), 3) if len(x) else None, "median": round(float(np.median(x)), 3) if len(x) else None,
            "win": round(float((bk.R2[m] > 0).mean() * 100), 1) if m.any() else None}


def arm_report(name, raw, side, ctrl=None):
    m = cooldown(raw & EL)
    pc = pc_of(raw & EL, ctrl) if ctrl is not None else None
    rec = {w: {"A2": stats(m & W[w]), **({"PC": stats(m & W[w], pc)} if pc is not None else {})} for w in ("MINE", "VERIFY", "HOLDOUT")}
    mm = m & MV
    rec["MINE+VERIFY"] = verdict_v2(A2[mm], D[mm], tk[mm], ALPHA, mine_sign=np.sign(rec["MINE"]["A2"]["mean"] or 0), side=side)
    mA = rec["MINE"]["A2"]["mean"]
    stop = mA is None or side * mA < 0.25
    if pc is not None:
        rec["MINE+VERIFY_PC"] = stats(mm, pc)
        mP = rec["MINE"]["PC"]["mean"]; stop = stop or mP is None or side * mP < 0
        ok_pc = (side * (rec["MINE+VERIFY_PC"]["mean"] or 0) >= 0.25 and side * (rec["MINE"]["PC"]["mean"] or 0) > 0
                 and side * (rec["VERIFY"]["PC"]["mean"] or 0) > 0)
        rec["pattern_condition"] = bool(ok_pc)
    rec["first_test"] = {"MINE_A2": mA, **({"MINE_PC": rec["MINE"]["PC"]["mean"]} if pc is not None else {}), "STOP": bool(stop)}
    v = rec["MINE+VERIFY"]["verdict"]
    if v == "SUPPORTED" and side * (rec["VERIFY"]["A2"]["mean"] or 0) <= 0:
        v = "NULL"
    if pc is not None and v != "NULL" and not rec["pattern_condition"]:
        v = "PATTERN_ADDS_NOTHING"
    rec["verdict"] = "STOP" if stop else v
    rec["bands"] = {b: stats(mm & (bk.band == k)) for k, b in enumerate(("<21", "21-89", ">=89"))}
    log(name, {w: rec[w] for w in ("MINE", "VERIFY", "HOLDOUT")})
    log(name, rec["MINE+VERIFY"], rec.get("MINE+VERIFY_PC"), "→", rec["verdict"], "first", rec["first_test"])
    return rec


R = {"seal": SEAL, "universe_eligible": int(EL.sum())}
R["H1_WP_UP"] = arm_report("H1_WP_UP", flag["wp_up"], +1)
R["H2_WC_UP"] = arm_report("H2_WC_UP", flag["wc_up"], +1, ctrl=flag["bo_up"])
R["H3_WP_DN"] = arm_report("H3_WP_DN", flag["wp_dn"], -1)
R["H4_WC_DN"] = arm_report("H4_WC_DN", flag["wc_dn"], -1, ctrl=flag["bo_dn"])

DS = {}
def desc(name, raw):
    m = cooldown(raw & EL); DS[name] = {w: stats(m & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}; log("desc", name, DS[name])
desc("bo_up (control)", flag["bo_up"]); desc("bo_dn (control)", flag["bo_dn"])
desc("W2 ↑↓ any", s["wk2"] == "↑↓"); desc("W2 ↓↑ any", s["wk2"] == "↓↑")
desc("W2 ↑↓ non-strict", (s["wk2"] == "↑↓") & ~flag["wk2_strict"]); desc("W2 ↓↑ non-strict", (s["wk2"] == "↓↑") & ~flag["wk2_strict"])
for t_ in ("↑↓", "↓↑"):
    for p_ in ("▲", "▼", "="):
        desc(f"W2 {t_}{p_}", (s["wk2"] == t_) & (s["wk2_pos"] == p_))
    for c_ in ("++", "+−", "−+", "−−"):
        desc(f"W2 {t_} col {c_}", (s["wk2"] == t_) & (s["wk2_col"] == c_))
R["descriptive"] = DS
R["k_pass"] = sum(R[h]["verdict"] == "SUPPORTED" for h in ("H1_WP_UP", "H2_WC_UP", "H3_WP_DN", "H4_WC_DN"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", {h: R[h]["verdict"] for h in ("H1_WP_UP", "H2_WC_UP", "H3_WP_DN", "H4_WC_DN")})
