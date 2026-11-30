"""ZONE_BREAK_VETO_FWD_V1 — forward read. usage:
  backend/.venv/bin/python research_out/zone_break_veto_fwd_v1/read.py <seal16> [--interim | --dry LO HI]"""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json"))
for f, sh in SP["frozen_code_sha256"].items():
    assert hashlib.sha256(open(f"{H}/{f}", "rb").read()).hexdigest() == sh, f"{f} changed after the seal → STOP"
sys.path.insert(0, H); sys.path.insert(0, f"{RO}/protocol_v2")
from detect import events, Store, paths
from book2 import block_bound, day_bound
today = time.strftime("%Y-%m-%d"); W = SP["windows"]
mode = "dry" if "--dry" in sys.argv else "interim" if "--interim" in sys.argv else "final"
if mode == "dry": lo, hi = sys.argv[sys.argv.index("--dry") + 1: sys.argv.index("--dry") + 3]
elif mode == "interim": assert today >= W["interim_on_or_after"], "interim not open"; lo, hi = W["halves"][0]
else: assert today >= W["final_on_or_after"], "final read not open"; lo, hi = W["FORWARD"]
K = SP["tests"]["k"]; ALPHA = 0.05 / K
st = Store.get(); N = st.N; day = np.asarray(st.day).astype(np.int64); nd = len(st.days); last = nd - 1
O = pd.read_parquet(paths.OUTCOMES, columns=["R_h20", "R_book60", "eligible", "matured_h20"]); elig = O.eligible.to_numpy(bool)
mat = np.asarray(st.Mkind["h20"])
def mkt(r):
    ok = elig & np.isfinite(r); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], r[ok], minlength=nd)
    return r - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
Mh = mkt(O.R_h20.to_numpy(float)); M60 = mkt(O.R_book60.to_numpy(float))
E = events(st, lo, hi); r = E.row.to_numpy()
E = E[elig[r] & np.isfinite(Mh[r]) & (mat[r] >= 0) & (mat[r] <= last)].copy(); r = E.row.to_numpy()
E["M"] = Mh[r]; E["M60"] = M60[r]
out = {"name": SP["name"], "seal": SEAL, "mode": mode, "window": [lo, hi], "read_on": today, "lake_last_day": str(st.days[-1]),
       "breakouts": int(len(E)), "veto_share": round(float(E.VETO.mean()), 3) if len(E) else None}
for hname, flag in (("H0_union", "VETO"), ("H1_wide", "WIDE"), ("H2_price", "PRICE"), ("H3_ext", "EXT")):
    a = E[~E[flag]].groupby("d").M.mean(); b = E[E[flag]].groupby("d").M.mean(); j = a.index.intersection(b.index)
    x = (a[j] - b[j]).to_numpy(); dd = np.asarray(j)
    rec = {"shared_days": int(len(j)), "n_flag": int(E[flag].sum()), "n_rest": int((~E[flag]).sum())}
    if len(j) < 20: out[hname] = {**rec, "verdict": "NO_DATA"}; continue
    mean = float(x.mean()); bb = block_bound(x, dd, ALPHA, +1, mb=20); db = day_bound(x, dd, ALPHA, +1)
    halves = {f"half{i+1}": (round(float(x[(dd >= hl) & (dd <= hh)].mean()), 3) if ((dd >= hl) & (dd <= hh)).sum() >= 10 else None) for i, (hl, hh) in enumerate(W["halves"])}
    rec.update({"delta_rest_minus_flag": round(mean, 3), "block_bound": round(bb, 3), "day_bound": round(db, 3), "halves": halves,
                "flag_M": round(float(E[E[flag]].M.mean()), 3), "flag_M_med": round(float(E[E[flag]].M.median()), 3),
                "rest_M": round(float(E[~E[flag]].M.mean()), 3), "rest_M_med": round(float(E[~E[flag]].M.median()), 3),
                "book60_rest_minus_flag": round(float(E[~E[flag]].M60.mean() - E[E[flag]].M60.mean()), 3),
                "first_test_STOP": bool(mean <= 0)})
    lo_, hi_ = np.nanpercentile(E.M, [1, 99]); Et = E.assign(Mt=E.M.clip(lo_, hi_))          # descriptive: 1/99-winsorised (tails, split seams)
    at = Et[~Et[flag]].groupby("d").Mt.mean(); bt = Et[Et[flag]].groupby("d").Mt.mean(); jt = at.index.intersection(bt.index)
    rec["delta_winsor_1_99"] = round(float((at[jt] - bt[jt]).mean()), 3)
    if mode != "final": rec["verdict"] = f"DESCRIPTIVE ({mode})"
    elif mean <= 0: rec["verdict"] = "NULL (first test STOP)"
    elif mean >= 0.19 and bb > 0 and len(j) >= 200 and all(v is not None and v > 0 for v in halves.values()): rec["verdict"] = "SUPPORTED"
    elif mean >= 0.095 and db > 0: rec["verdict"] = "WEAK"
    else: rec["verdict"] = "NULL"
    out[hname] = rec; print(hname, {k: rec[k] for k in ("shared_days", "n_flag", "delta_rest_minus_flag", "block_bound", "halves", "verdict")}, flush=True)
sn = os.path.join(H, "snap")
if os.path.exists(os.path.join(sn, "MANIFEST.jsonl")):
    P = pd.concat([pd.read_parquet(os.path.join(sn, f)) for f in sorted(os.listdir(sn)) if f.endswith(".parquet")], ignore_index=True)
    P = P[(P.d >= lo) & (P.d <= hi)]; now = set(zip(E.sym, E.d)); then = set(zip(P.sym, P.d))
    out["snapshot_vs_recompute"] = {"snap": len(then), "now_eligible": len(now), "both": len(now & then)}
else:
    out["snapshot_vs_recompute"] = "NO_SNAPSHOT"
fn = {"final": "RESULT.json", "interim": "INTERIM.json", "dry": f"DRY_{lo}_{hi}.json"}[mode]
json.dump(out, open(f"{H}/{fn}", "w"), indent=1, ensure_ascii=False); print("wrote", fn)
