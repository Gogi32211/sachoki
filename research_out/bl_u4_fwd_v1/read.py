"""BL_U4_FWD_V1 — forward read. usage: backend/.venv/bin/python research_out/bl_u4_fwd_v1/read.py <seal16> [--interim | --dry LO HI]"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend")); sys.path.insert(0, f"{RO}/autoresearch")
import numpy as np, pandas as pd
from analytics.engine import Store, rows_for                                   # noqa: E402
from harness import _boot                                                      # noqa: E402
SP = json.load(open(f"{H}/spec.json")); st = Store.get(); today = time.strftime("%Y-%m-%d")
mode = "dry" if "--dry" in sys.argv else "interim" if "--interim" in sys.argv else "final"
if mode == "dry":
    lo, hi = sys.argv[sys.argv.index("--dry") + 1: sys.argv.index("--dry") + 3]
elif mode == "interim":
    assert today >= "2027-11-08", "interim opens 2027-11-08"; lo, hi = "2026-11-09", "2027-08-31"
else:
    assert today >= "2028-11-06", "final read opens 2028-11-06"; lo, hi = SP["windows"]["FORWARD"]
as_of = int(np.searchsorted(st.days, today, side="right") - 1)
arm = rows_for(st, SP["terms"], lo, hi)
base = rows_for(st, [{"atom": "C:atrq", "in": [4]}], lo, hi); base = np.setdiff1d(base, arm, assume_unique=True)
def take(R, k):
    a = np.asarray(st.Akind[k][R], float); m = np.asarray(st.Mkind[k][R]); ok = np.isfinite(a) & (m >= 0) & (m <= as_of)
    return a[ok], np.asarray(st.days)[np.asarray(st.day[R[ok]])], R[ok]
out = {"seal": SEAL, "mode": mode, "window": [lo, hi], "read_on": today}
for k in ("h10", "book60"):
    xa, da, Ra = take(arm, k); xb, db, _ = take(base, k)
    if len(xa) < 20:
        out[k] = {"n": int(len(xa)), "delta": None}; continue
    dl = float(xa.mean() - xb.mean()); bs = _boot(xa, da, xb, db); p = float((1 + (bs <= 0).sum()) / (1 + len(bs)))
    mid = sorted(set(da))[len(set(da)) // 2]
    halves = [float(xa[da < mid].mean() - xb[db < mid].mean()), float(xa[da >= mid].mean() - xb[db >= mid].mean())]
    yrs = {y: round(float(xa[da.astype("U4") == y].mean() - xb[db.astype("U4") == y].mean()), 3) for y in sorted(set(da.astype("U4")))}
    out[k] = {"n": int(len(xa)), "days": int(len(set(da))), "tickers": int(len(np.unique(np.asarray(st.tid[Ra])))), "delta": round(dl, 3),
              "p_block": round(p, 4), "halves": [round(x, 3) for x in halves], "arm_median": round(float(np.median(xa)), 3),
              "base_median": round(float(np.median(xb)), 3), "win_arm": round(float((xa > 0).mean() * 100), 1), "years": yrs}
h = out["h10"]; b = out["book60"]
if h.get("delta") is None:
    v = "NO_DATA"
elif h["delta"] >= 0.5 and h["p_block"] <= 0.10 and h["days"] >= 150 and min(h["halves"]) > 0 and (b.get("delta") or 0) > 0:
    v = "CONFIRMED"
elif h["delta"] <= -0.25:
    v = "REFUTED"
elif h["delta"] > 0 and min(h["halves"]) > 0:
    v = "WEAK"
else:
    v = "NULL"
out["verdict"] = v if mode == "final" else f"({v} — {mode}, not a verdict)"
json.dump(out, open(f"{H}/{mode.upper()}.json", "w"), indent=1); print(json.dumps(out, indent=1))
