"""VETO_C1C3_FWD_V1 — forward read. usage:
  backend/.venv/bin/python research_out/veto_c1c3_fwd_v1/read.py <seal16> [--interim | --dry LO HI]
final (default) opens 2029-01-08 · --interim opens 2028-01-10 (first 12 months, DESCRIPTIVE) · --dry LO HI = code check on SEEN days."""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json"))
for f, sh in SP["frozen_code_sha256"].items():
    assert hashlib.sha256(open(f"{H}/{f}", "rb").read()).hexdigest() == sh, f"{f} changed after the seal → STOP"
sys.path.insert(0, H); sys.path.insert(0, f"{RO}/protocol_v2")
from arms import ARMS, OVERLAP, Store, fires, frame
from book2 import verdict_v3, block_bound

today = time.strftime("%Y-%m-%d")
mode = "dry" if "--dry" in sys.argv else "interim" if "--interim" in sys.argv else "final"
W = SP["windows"]
if mode == "dry":
    lo, hi = sys.argv[sys.argv.index("--dry") + 1: sys.argv.index("--dry") + 3]
elif mode == "interim":
    assert today >= W["interim_on_or_after"], f"interim opens {W['interim_on_or_after']}"; lo, hi = W["halves"][0]
else:
    assert today >= W["final_on_or_after"], f"final read opens {W['final_on_or_after']}"; lo, hi = W["FORWARD"]
K = SP["tests"]["k"]; ALPHA = 0.05 / K; SIDE = -1

st = Store.get(); last = len(st.days) - 1
FR = {k: frame(st, k) for k in ("h20", "book60")}
F = {a: fires(st, t, lo, hi) for a, t in {**ARMS, **OVERLAP}.items()}
out = {"name": SP["name"], "seal": SEAL, "mode": mode, "window": [lo, hi], "read_on": today, "lake_last_day": str(st.days[-1]),
       "primary": "h20 market-excess M (raw − same-day mean of eligible bars)"}


def matured(R, X):
    ok = np.isfinite(X["M"][R]) & (X["mat"][R] >= 0) & (X["mat"][R] <= last)
    return R[ok]


for a in ARMS:
    X = FR["h20"]; R = matured(F[a], X)
    d = X["d"][R]; m = X["M"][R]
    rec = {"events": int(len(R))}
    if len(R) < 20:
        out["H_" + a] = {**rec, "verdict": "NO_DATA"}; continue
    rec["first_test"] = {"M_mean": round(float(m.mean()), 3), "STOP": bool(m.mean() >= 0)}
    v = verdict_v3(X["R"][R], m, d, X["tk"][R], ALPHA, side=SIDE, a2=X["A2"][R])
    halves = {}
    for i, (hlo, hhi) in enumerate(W["halves"]):
        s = (d >= hlo) & (d <= hhi)
        halves[f"half{i+1}"] = round(float(m[s].mean()), 3) if s.sum() >= 20 else None
    rec.update({k: v[k] for k in v if k not in ("eras", "flags", "works_in", "against_in")}); rec["halves_M"] = halves
    rec["months_M"] = {k: round(float(x), 3) for k, x in pd.Series(m).groupby(pd.Series(d).str[:7]).mean().items()}
    rec["bands_M"] = {nm: round(float(m[X["band"][R] == b].mean()), 3) if (X["band"][R] == b).sum() >= 20 else None
                      for b, nm in enumerate(("<$21", "$21-89", ">=$89"))}
    dm = pd.Series(m).groupby(d).mean(); rec["day_weighted_M"] = round(float(dm.mean()), 3)
    Y = FR["book60"]; R6 = matured(F[a], Y)
    rec["book60_descriptive"] = {"events": int(len(R6)), "M": round(float(Y["M"][R6].mean()), 3) if len(R6) else None,
                                 "A2": round(float(np.nanmean(Y["A2"][R6])), 3) if len(R6) else None}
    if mode != "final":
        rec["verdict"] = f"DESCRIPTIVE ({mode})"
    elif rec["first_test"]["STOP"]:
        rec["verdict"] = "NULL (first test STOP: M >= 0)"
    else:
        base = v["verdict"].split(" ")[0]
        both = all(x is not None and x < 0 for x in halves.values())
        if base == "SUPPORTED" and not both:
            base = "WEAK" if (-v["mkt_mean"] >= 0.095 and -v["day_bound"] > 0) else "NULL"
        rec["verdict"] = base
    out["H_" + a] = rec
    print(a, {k: rec.get(k) for k in ("events", "days", "tickers", "raw_mean", "mkt_mean", "block_bound", "day_bound", "halves_M", "verdict")}, flush=True)

c1, c3, s2 = (set(F[k].tolist()) for k in ("C1", "C3", "S2D_gate_atom"))
X = FR["h20"]; R = matured(np.array(sorted(c3 - s2), np.int64), X)
out["overlap"] = {"C1∩C3/C1": round(len(c1 & c3) / max(len(c1), 1), 3), "C3∩S2D/C3": round(len(c3 & s2) / max(len(c3), 1), 3),
                  "C3_outside_S2D_M_h20": round(float(X["M"][R].mean()), 3) if len(R) else None}
# snapshot vs recompute (descriptive): fires as stamped each night vs fires recomputed now
sn = os.path.join(H, "snap")
if os.path.exists(os.path.join(sn, "MANIFEST.jsonl")):
    P = pd.concat([pd.read_parquet(os.path.join(sn, f)) for f in sorted(os.listdir(sn)) if f.endswith(".parquet")], ignore_index=True)
    P = P[(P.d >= lo) & (P.d <= hi)]; agree = {}
    for a in ARMS:
        now = set(zip(X["sym"][F[a]], X["d"][F[a]])); then = set(zip(P[P.arm == a].sym, P[P.arm == a].d))
        agree[a] = {"snap": len(then), "now": len(now), "both": len(now & then)}
    out["snapshot_vs_recompute"] = agree
else:
    out["snapshot_vs_recompute"] = "NO_SNAPSHOT"
fn = {"final": "RESULT.json", "interim": "INTERIM.json", "dry": f"DRY_{lo}_{hi}.json"}[mode]
json.dump(out, open(f"{H}/{fn}", "w"), indent=1, ensure_ascii=False)
print("overlap", out["overlap"]); print("wrote", fn)
