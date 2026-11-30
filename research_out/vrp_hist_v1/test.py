"""VRP_HIST_V1 test. usage: backend/.venv/bin/python research_out/vrp_hist_v1/test.py <seal16>"""
import os, sys, json, hashlib
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); W = SP["windows"]; K = 3; ALPHA = 0.05 / K
sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{RO}/protocol_v2")
from analytics import paths
from analytics.engine import Store
from book2 import block_bound, day_bound
st = Store.get(); tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); N = st.N
B = pd.read_parquet(paths.BARS, columns=["sym", "d", "close", "atr_14"]); B["d"] = B.d.astype(str)
O = pd.read_parquet(paths.OUTCOMES, columns=["R_h20", "R_book60", "A_h20", "A_book60", "eligible"])
F = pd.read_parquet(f"{RO}/options_flow_v1/data/features.parquet", columns=["u", "d", "S", "iv_atm"]); F["d"] = F.d.astype(str)
F = F[(F.d >= W["MINE"][0]) & (F.d <= W["VERIFY"][1])]
key = pd.Series(np.arange(N), index=pd.MultiIndex.from_arrays([B.sym, B.d]))
F["row"] = key.reindex(pd.MultiIndex.from_arrays([F.u, F.d])).to_numpy(); F = F.dropna(subset=["row"]); F["row"] = F.row.astype(np.int64)
r = F.row.to_numpy(); c = B.close.to_numpy(float); atr = B.atr_14.to_numpy(float)
atrp = atr / c; r20 = np.minimum(r + 20, N - 1); ok20 = tid[r20] == tid[r]
F["atrp"] = atrp[r]; F["VRP"] = F.iv_atm / (F.atrp * np.sqrt(252))
F["VOLX"] = np.where(ok20, (atrp[r20] / atrp[r] - 1) * 100, np.nan)
F["R"] = O.R_h20.to_numpy(float)[r]; F["R60"] = O.R_book60.to_numpy(float)[r]; F["A2"] = O.A_h20.to_numpy(float)[r]; F["elig"] = O.eligible.to_numpy(bool)[r]
F["di"] = day[r]
n0 = len(F); F = F[np.isfinite(F.VRP) & (F.VRP > 0) & (F.atrp > 0) & (np.abs(np.log(F.S / c[r])) <= 0.3) & F.elig].copy()
print("rows joined", n0, "kept", len(F), "tickers", F.u.nunique(), flush=True)
# states (pre-registered fallback rule)
comp = F.VRP <= 0.65; evp = F.VRP >= 1.35; shares = {"COMPLACENT": round(float(comp.mean()), 4), "EVENT": round(float(evp.mean()), 4)}
rule = "app thresholds"
if not all(0.03 <= v <= 0.50 for v in shares.values()):
    q = F.groupby("d").VRP.rank(pct=True); comp = q <= 0.2; evp = q > 0.8; rule = "same-day quintiles (fallback)"
F["state"] = np.where(comp, "COMPLACENT", np.where(evp, "EVENT", "BALANCED"))
print("state shares (app thresholds)", shares, "→ rule:", rule, flush=True)
# ATR-quintile cells within the universe, per day
F["atrq"] = F.groupby("d").atrp.rank(pct=True).mul(5).apply(np.ceil).clip(1, 5)
for x in ("VOLX", "R", "R60"):
    F[x + "_c"] = F[x] - F.groupby(["d", "atrq"])[x].transform("mean")
F["M"] = F.R - F.groupby("d").R.transform("mean")
lastday = len(st.days) - 1
def window_mask(name, h):
    lo, hi = W[name]; m = (F.d >= lo) & (F.d <= hi)
    if name == "MINE":
        bi = np.searchsorted(st.days, hi, side="right") - 1; m &= F.di + h <= bi
    return m & (F.di + h <= lastday)
def contrast(x, arm, m):
    a = F[m & (F.state == arm)].groupby("d")[x].mean(); b = F[m & (F.state == "BALANCED")].groupby("d")[x].mean()
    j = a.dropna().index.intersection(b.dropna().index); return (a[j] - b[j]), j
res = {"name": SP["name"], "seal": SEAL, "rows": int(len(F)), "tickers": int(F.u.nunique()), "rule": rule, "shares_app": shares,
       "state_share_by_year": {k: v for k, v in F.groupby(F.d.str[:4]).state.value_counts(normalize=True).round(3).unstack().to_dict(orient="index").items()},
       "universe_M_vs_market_note": "contrasts are inside the universe; A2 per state reported"}
def run(hname, x, arm, h, side, alpha):
    out = {}
    for w in ("MINE", "VERIFY"):
        s, _ = contrast(x, arm, window_mask(w, h)); out[w] = round(float(s.mean()), 3) if len(s) else None
    mall = window_mask("MINE", h) | window_mask("VERIFY", h); s, j = contrast(x, arm, mall)
    sd = side if side else (np.sign(out["MINE"]) or 1)
    x_ = s.to_numpy(); dd = np.asarray(j)
    bb = block_bound(x_, dd, alpha, int(sd), mb=20); db = day_bound(x_, dd, alpha, int(sd))
    sub = F[mall & (F.state == arm)]
    out.update({"pooled": round(float(x_.mean()), 3), "side": int(sd), "block_bound": round(bb, 3), "day_bound": round(db, 3), "days": int(len(j)),
                "tickers_arm": int(sub.u.nunique()), "n_arm": int(len(sub))})
    return out
R = {}
R["H1_VOLX"] = run("H1", "VOLX_c", "COMPLACENT", 20, +1, ALPHA)
h1 = R["H1_VOLX"]; h1_pass = h1["pooled"] >= 10 and h1["block_bound"] > 0 and (h1["MINE"] or 0) > 0 and (h1["VERIFY"] or 0) > 0
R["H1_VOLX"]["verdict"] = "PASS" if h1_pass else "FAIL"
R["H1_VOLX"]["EVENT_minus_BALANCED_volx"] = run("x", "VOLX_c", "EVENT", 20, +1, ALPHA)["pooled"]
def verdict(o, alpha_note):
    sd = o["side"]; same = (o["MINE"] or 0) * sd > 0 and (o["VERIFY"] or 0) * sd > 0
    if sd * o["pooled"] >= 0.19 and sd * o["block_bound"] > 0 and same and o["days"] >= 200 and o["tickers_arm"] >= 100: return "FORWARD_CANDIDATE"
    if sd * o["pooled"] >= 0.095 and sd * o["day_bound"] > 0: return "WEAK"
    return "NULL"
o2 = run("H2", "R_c", "COMPLACENT", 20, 0, ALPHA / 2); o2["verdict"] = verdict(o2, "a/2") if h1_pass else "STOPPED (H1 failed) — descriptive: " + verdict(o2, "a/2")
o3 = run("H3", "R_c", "EVENT", 20, -1, ALPHA); o3["verdict"] = verdict(o3, "a")
R["H2_COMPLACENT_RET"] = o2; R["H3_EVENT_RET"] = o3
# descriptive
D = {}
for x, h in (("R60_c", 60), ("M", 20)):
    D[x] = {arm: run("d", x, arm, h, +1, ALPHA)["pooled"] for arm in ("COMPLACENT", "EVENT")}
g = F[window_mask("MINE", 20) | window_mask("VERIFY", 20)]
D["per_state"] = g.groupby("state").agg(n=("R", "size"), raw=("R", "mean"), raw_med=("R", "median"), win=("R", lambda v: (v > 0).mean() * 100),
                                        A2=("A2", "mean"), M=("M", "mean"), volx=("VOLX", "mean")).round(3).to_dict(orient="index")
ivq = g.groupby("d").iv_atm.rank(pct=True).mul(5).apply(np.ceil); D["by_IV_quintile_R_c"] = g.groupby(ivq).R_c.mean().round(3).to_dict()
D["by_ATR_quintile_M"] = g.groupby("atrq").M.mean().round(3).to_dict()
D["bands_R_c"] = {arm: {b: round(float(g[(g.state == arm) & (pd.cut(g.R * 0 + c[g.row], [0, 21, 89, 1e9], labels=False) == i)].R_c.mean()), 3)
                         for i, b in enumerate(("<$21", "$21-89", ">=$89"))} for arm in ("COMPLACENT", "EVENT", "BALANCED")}
res["tests"] = R; res["descriptive"] = D
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
print(json.dumps(R, indent=1, ensure_ascii=False)); print(json.dumps(D, ensure_ascii=False)[:2500])
