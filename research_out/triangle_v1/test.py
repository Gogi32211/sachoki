"""TRIANGLE_V1 — the sealed test (spec.json / SPEC.md). Needs data/events.parquet (features.py, no outcomes).
usage: backend/.venv/bin/python research_out/triangle_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound, verdict_v2                     # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = 0.05 / 3; HO = WIN["HOLDOUT_descriptive"]
bk = Book21(first="2004-01-02", last="2026-10-28")
n = bk.n; tk = bk.tk; D = bk.D; A2 = bk.A2; c = bk.c
VOL = bk.B.volume.to_numpy(float); AV = bk.B.avg_vol_20d.to_numpy(float)
EL = bk.ok & np.isfinite(A2)
log("frame", n, "eligible", int(EL.sum()))
idx = np.arange(n)
W = {w: bk.in_window(idx, *WIN[w]) for w in ("MINE", "VERIFY")}; W["HOLDOUT"] = bk.in_window(idx, *HO); MV = W["MINE"] | W["VERIFY"]

E = pd.read_parquet(f"{H}/data/events.parquet")
E["row"] = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.astype(str).to_numpy())
log("events", len(E), "on frame", round(float((E.row >= 0).mean()), 4))
E = E[E.row >= 0].copy(); E["span"] = (E.end_local - E.i_local).clip(lower=1)
assert (bk.tk[E.row.to_numpy()] == E.ticker.to_numpy()).all()


def cooldown(rows, gap=20):
    rows = np.sort(np.unique(rows)); keep = []; last_t, last_i = None, -10**9
    for r in rows:
        if tk[r] != last_t or r - last_i > gap:
            keep.append(r); last_t, last_i = tk[r], r
    return np.array(keep, np.int64)


def mask_of(rows):
    m = np.zeros(n, bool); m[rows] = True; return m


def stats(m):
    x = A2[m]
    return {"n": int(m.sum()), "mean": round(float(np.mean(x)), 3) if len(x) else None, "median": round(float(np.median(x)), 3) if len(x) else None,
            "win": round(float((bk.R2[m] > 0).mean() * 100), 1) if len(x) else None}


def arm_report(name, rows, side=+1):
    m = mask_of(rows) & EL
    rec = {w: stats(m & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
    mm = m & MV; rec["MINE+VERIFY"] = verdict_v2(A2[mm], D[mm], tk[mm], ALPHA, mine_sign=np.sign(rec["MINE"]["mean"] or 0), side=side)
    rec["first_test"] = {"MINE_mean": rec["MINE"]["mean"], "STOP": not (side * (rec["MINE"]["mean"] or -9 * side) >= 0.25)}
    rec["VERIFY_sign_ok"] = bool(side * (rec["VERIFY"]["mean"] or 0) > 0)
    rec["bands"] = {b: stats(mm & (bk.band == k)) for k, b in enumerate(("<21", "21-89", ">=89"))}
    v = rec["MINE+VERIFY"]["verdict"]
    rec["verdict"] = "STOP" if rec["first_test"]["STOP"] else (v if (v != "SUPPORTED" or rec["VERIFY_sign_ok"]) else "NULL")
    log(name, "MINE", rec["MINE"], "VERIFY", rec["VERIFY"], "HOLDOUT", rec["HOLDOUT"]); log(name, rec["MINE+VERIFY"], "→", rec["verdict"])
    return rec, m


R = {"seal": SEAL, "universe_eligible": int(EL.sum())}
TRI = E.tri.to_numpy(bool)
up_tri = cooldown(E.row[(E.kind == "B") & (E.dir == 1) & TRI].to_numpy())
form_tri = cooldown(E.row[(E.kind == "F") & TRI].to_numpy())
R["H1_UP_BREAK"], M1 = arm_report("H1_UP_BREAK", up_tri)
R["H2_FORM"], M2 = arm_report("H2_FORM", form_tri)

# ── H3: Coil-Floor fires inside an ACTIVE triangle span ─────────────────────────────────────────────────────────
F_ = E[(E.kind == "F") & TRI]
diff = np.zeros(n + 1, np.int64); r0 = F_.row.to_numpy(); r1 = np.minimum(r0 + F_.span.to_numpy(), bk.ends_of[r0])
np.add.at(diff, r0, 1); np.add.at(diff, r1, -1); ACTIVE = np.cumsum(diff)[:n] > 0
log("ACTIVE triangle rows", int(ACTIVE.sum()), "share of eligible", round(float((ACTIVE & EL).sum() / EL.sum()), 4))
CF = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); CF = CF[CF.setup == "🧊Coil-Floor"]
cr = bk.rows_of("sym", CF.ticker.to_numpy(), CF.d.astype(str).to_numpy()); cr = np.unique(cr[cr >= 0])
COIL = mask_of(cr) & EL
log("Coil-Floor fires", len(CF), "on frame eligible", int(COIL.sum()))
ARM3 = COIL & ACTIVE; BASE3 = COIL & ~ACTIVE


def contrast(ma, mb, q, nb=5000, mb_=20, seed=20261124):
    da, db_ = D[ma], D[mb]; xa, xb = A2[ma], A2[mb]
    days = np.unique(np.r_[da, db_]); ia, ib = np.searchsorted(days, da), np.searchsorted(days, db_)
    sa, wa = np.bincount(ia, xa, len(days)), np.bincount(ia, None, len(days)).astype(float)
    sb, wb = np.bincount(ib, xb, len(days)), np.bincount(ib, None, len(days)).astype(float)
    rng = np.random.default_rng(seed); N = len(days); out = np.empty(nb); outd = np.empty(nb)
    for b in range(nb):
        ix = np.empty(N, np.int64); i = 0
        while i < N:
            s_ = rng.integers(N); L_ = rng.geometric(1 / mb_); kk = min(L_, N - i); ix[i:i + kk] = (s_ + np.arange(kk)) % N; i += kk
        out[b] = sa[ix].sum() / max(wa[ix].sum(), 1e-9) - sb[ix].sum() / max(wb[ix].sum(), 1e-9)
        jx = rng.integers(0, N, N); outd[b] = sa[jx].sum() / max(wa[jx].sum(), 1e-9) - sb[jx].sum() / max(wb[jx].sum(), 1e-9)
    return float(np.percentile(out, q)), float(np.percentile(outd, q))


h3 = {}
for w in ("MINE", "VERIFY", "HOLDOUT"):
    a, b = stats(ARM3 & W[w]), stats(BASE3 & W[w])
    h3[w] = {"arm": a, "base": b, "delta": round(a["mean"] - b["mean"], 3) if a["n"] and b["n"] else None}
am, bm = ARM3 & MV, BASE3 & MV
share = float(am.sum() / max((COIL & MV).sum(), 1))
delta = float(A2[am].mean() - A2[bm].mean()) if am.any() else float("nan")
yrs = sorted(set(D[am].astype("U4")))
yd = {y: float(A2[am & (D.astype("U4") == y)].mean() - A2[bm & (D.astype("U4") == y)].mean()) for y in yrs if (bm & (D.astype("U4") == y)).any()}
pos = {y: max(v, 0) for y, v in yd.items()}; share_max = max(pos.values()) / max(sum(pos.values()), 1e-9) if pos else 1.0
bb, db = contrast(am, bm, 100 * ALPHA) if am.sum() >= 2 else (float("nan"), float("nan"))
stop3 = (h3["MINE"]["delta"] is None or h3["MINE"]["delta"] < 0.25 or am.sum() < 200 or share > 0.8)
ok3 = (delta >= 0.5 and bb > 0 and (h3["MINE"]["delta"] or 0) > 0 and (h3["VERIFY"]["delta"] or 0) > 0 and sum(v > 0 for v in yd.values()) >= 12
       and share_max <= 0.25 and len(np.unique(D[am])) >= 200 and len(np.unique(tk[am])) >= 100)
v3 = "STOP" if stop3 else ("SUPPORTED" if ok3 else ("WEAK" if delta >= 0.3 and db > 0 else "NULL"))
R["H3_COIL_IN_TRI"] = {**h3, "MINE+VERIFY": {"arm_n": int(am.sum()), "base_n": int(bm.sum()), "arm_share_of_coil": round(share, 4), "delta": round(delta, 3),
                       "block_bound": round(bb, 3), "day_bound": round(db, 3), "years_sign": f"{sum(v > 0 for v in yd.values())}/{len(yd)}",
                       "yearly_delta": {y: round(v, 2) for y, v in yd.items()}, "max_year_share": round(share_max, 3),
                       "unique_days": int(len(np.unique(D[am]))), "tickers": int(len(np.unique(tk[am])))},
                       "first_test": {"MINE_delta": h3["MINE"]["delta"], "STOP": bool(stop3)}, "verdict": v3,
                       "bands": {bn: {"arm": stats(am & (bk.band == k)), "base": stats(bm & (bk.band == k))} for k, bn in enumerate(("<21", "21-89", ">=89"))}}
log("H3", R["H3_COIL_IN_TRI"]["MINE+VERIFY"], "→", v3); log("H3 windows", h3)

# ── descriptive ─────────────────────────────────────────────────────────────────────────────────────────────────
DS = {}
def desc(name, rows):
    m = mask_of(rows) & EL
    DS[name] = {w: stats(m & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}; log("desc", name, DS[name])
desc("down_break_tri", cooldown(E.row[(E.kind == "B") & (E.dir == -1) & TRI].to_numpy()))
desc("up_break_wedge", cooldown(E.row[(E.kind == "B") & (E.dir == 1) & ~TRI].to_numpy()))
desc("down_break_wedge", cooldown(E.row[(E.kind == "B") & (E.dir == -1) & ~TRI].to_numpy()))
desc("form_wedge", cooldown(E.row[(E.kind == "F") & ~TRI].to_numpy()))
for t_ in ("symmetric", "ascending", "descending", "falling_wedge", "rising_wedge"):
    desc(f"up_break_{t_}", cooldown(E.row[(E.kind == "B") & (E.dir == 1) & (E.type == t_)].to_numpy()))
    desc(f"form_{t_}", cooldown(E.row[(E.kind == "F") & (E.type == t_)].to_numpy()))
UB = E[(E.kind == "B") & (E.dir == 1) & TRI]
for lo, hi in ((0, 0.6), (0.6, 0.8), (0.8, 1.01)):
    desc(f"up_break_progress_{lo}-{hi}", cooldown(UB.row[(UB.progress >= lo) & (UB.progress < hi)].to_numpy()))
desc("up_break_touches>=8", cooldown(UB.row[UB.touches >= 8].to_numpy()))
vr = UB.row.to_numpy(); desc("up_break_vol>=1.5x", cooldown(vr[VOL[vr] >= 1.5 * AV[vr]]))
desc("up_break_vol<1.5x", cooldown(vr[VOL[vr] < 1.5 * AV[vr]]))
DS["coil_floor_all"] = {w: stats(COIL & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
DS["active_triangle_rows"] = {w: stats(ACTIVE & EL & W[w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
log("coil all", DS["coil_floor_all"], "active rows", DS["active_triangle_rows"])
R["descriptive"] = DS
R["k_pass"] = sum(R[h]["verdict"] in ("SUPPORTED",) for h in ("H1_UP_BREAK", "H2_FORM", "H3_COIL_IN_TRI"))
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=float)
log("done", {h: R[h]["verdict"] for h in ("H1_UP_BREAK", "H2_FORM", "H3_COIL_IN_TRI")})
