"""EDGE_RS_SPY_FWD_V1 — forward read. usage:
  backend/.venv/bin/python research_out/edge_rs_spy_fwd_v1/read.py <seal16> [--interim | --dry LO HI]
final opens 2029-01-08 · --interim opens 2028-01-10 (first 12 months, DESCRIPTIVE) · --dry LO HI = code check on SEEN days."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json"))
for f, sh in SP["frozen_code_sha256"].items():
    assert hashlib.sha256(open(f"{H}/{f}", "rb").read()).hexdigest() == sh, f"{f} changed after the seal → STOP"
sys.path.insert(0, H); sys.path.insert(0, f"{RO}/protocol_v2")
from arms import Store, fires, frame
from book2 import block_bound

today = time.strftime("%Y-%m-%d"); W = SP["windows"]
mode = "dry" if "--dry" in sys.argv else "interim" if "--interim" in sys.argv else "final"
if mode == "dry":
    lo, hi = sys.argv[sys.argv.index("--dry") + 1: sys.argv.index("--dry") + 3]
elif mode == "interim":
    assert today >= W["interim_on_or_after"], f"interim opens {W['interim_on_or_after']}"; lo, hi = W["halves"][0]
else:
    assert today >= W["final_on_or_after"], f"final read opens {W['final_on_or_after']}"; lo, hi = W["FORWARD"]
ALPHA = 0.05 / SP["tests"]["k"]; MB = SP["tests"]["block_mean_days"]
st = Store.get(); last = len(st.days) - 1; X = frame(st, "h20"); F = fires(st, lo, hi)
def matured(R):
    ok = np.isfinite(X["R"][R]) & (X["mat"][R] >= 0) & (X["mat"][R] <= last); return R[ok]
Rd, Ru = matured(F["DOWN"]), matured(F["UP"])
out = {"name": SP["name"], "seal": SEAL, "mode": mode, "window": [lo, hi], "read_on": today, "lake_last_day": str(st.days[-1])}
def arm(R):
    r = X["R"][R]; w, l = r[r > 0], r[r <= 0]
    return {"events": int(len(R)), "days": int(len(np.unique(X["d"][R]))), "tickers": int(len(np.unique(X["tk"][R]))),
            "raw_mean": round(float(r.mean()), 3) if len(r) else None, "raw_median": round(float(np.median(r)), 3) if len(r) else None,
            "win%": round(float((r > 0).mean() * 100), 1) if len(r) else None, "PF": round(float(w.sum() / max(-l.sum(), 1e-9)), 2) if len(r) else None,
            "M_mean": round(float(np.nanmean(X["M"][R])), 3) if len(r) else None}
out["DOWN"], out["UP"] = arm(Rd), arm(Ru)
def contrast(col):
    """day-level: mean over DOWN fire days of the day-mean minus mean over UP fire days; block bootstrap over the calendar of fire days."""
    d = np.r_[X["d"][Rd], X["d"][Ru]]; v = np.r_[X[col][Rd], X[col][Ru]]; g = np.r_[np.ones(len(Rd)), np.zeros(len(Ru))]
    D = pd.DataFrame({"d": d, "v": v, "g": g}).groupby("d").agg(v=("v", "mean"), g=("g", "first")).sort_index()
    # a day is DOWN or UP for every fire (SPY state is per day)
    days = D.index.to_numpy(); dv = D.v.to_numpy(); dg = D.g.to_numpy().astype(bool)
    est = float(dv[dg].mean() - dv[~dg].mean())
    rng = np.random.default_rng(SP["seed"]); n = len(days); bs = np.empty(5000)
    for b in range(5000):
        idx = np.empty(n, np.int64); i = 0
        while i < n:
            s0 = rng.integers(n); L = rng.geometric(1 / MB); k = min(L, n - i); idx[i:i + k] = (s0 + np.arange(k)) % n; i += k
        gg = dg[idx]; vv = dv[idx]
        bs[b] = vv[gg].mean() - vv[~gg].mean() if gg.any() and (~gg).any() else np.nan
    return est, float(np.nanpercentile(bs, 100 * ALPHA)), int(dg.sum()), int((~dg).sum())
res = {}
for hname, col, bar in (("H1", "R", SP["tests"]["H1_bar"]), ("H2", "M", SP["tests"]["H2_bar"])):
    if len(Rd) == 0 or len(Ru) == 0:
        res[hname] = {"verdict": "INCONCLUSIVE (an arm is empty)"}; continue
    est, lb, nd_down, nd_up = contrast(col)
    halves = {}
    for i, (hlo, hhi) in enumerate(W["halves"]):
        md = (X["d"][Rd] >= hlo) & (X["d"][Rd] <= hhi); mu_ = (X["d"][Ru] >= hlo) & (X["d"][Ru] <= hhi)
        halves[f"half{i+1}"] = round(float(np.nanmean(X[col][Rd][md]) - np.nanmean(X[col][Ru][mu_])), 3) if md.sum() >= 20 and mu_.sum() >= 20 else None
    rec = {"delta": round(est, 3), "lower_bound": round(lb, 3), "down_days": nd_down, "up_days": nd_up, "halves": halves}
    if mode != "final":
        rec["verdict"] = f"DESCRIPTIVE ({mode})"
    elif nd_down < SP["tests"]["min_down_days"]:
        rec["verdict"] = f"INCONCLUSIVE (DOWN fire days {nd_down} < {SP['tests']['min_down_days']})"
    elif est >= bar and lb > 0 and all(v is None or v > 0 for v in halves.values()):
        rec["verdict"] = "SUPPORTED"
    elif est >= bar / 2 and lb > -bar / 2:
        rec["verdict"] = "WEAK"
    else:
        rec["verdict"] = "NULL"
    res[hname] = rec
out["tests"] = res
# descriptive: RS age ≥ 21 inside, SPY sub-states, bands
spy = np.asarray(st.dense_arr("C:spy"))
out["spy_states_raw_mean"] = {s: round(float(np.nanmean(X["R"][R][spy[R] == s])), 3) if (spy[R] == s).sum() >= 20 else None
                              for R in [np.r_[Rd, Ru]] for s in (0, 1, 2, 3)}
sn = os.path.join(H, "snap")
if os.path.exists(os.path.join(sn, "MANIFEST.jsonl")):
    P = pd.concat([pd.read_parquet(os.path.join(sn, f)) for f in sorted(os.listdir(sn)) if f.endswith(".parquet")], ignore_index=True)
    P = P[(P.d >= lo) & (P.d <= hi)]
    out["snapshot_vs_recompute"] = {a: {"snap": int((P.arm == a).sum()), "now_all": int(len(fires(st, lo, hi, elig_only=False)[a]))} for a in ("DOWN", "UP")}
else:
    out["snapshot_vs_recompute"] = "NO_SNAPSHOT"
fn = {"final": "RESULT.json", "interim": "INTERIM.json", "dry": f"DRY_{lo}_{hi}.json"}[mode]
json.dump(out, open(f"{H}/{fn}", "w"), indent=1, ensure_ascii=False)
print(json.dumps({k: out[k] for k in ("DOWN", "UP", "tests")}, ensure_ascii=False)); print("wrote", fn)
