"""QUIET_BOTTOM_V1 test. usage: backend/.venv/bin/python research_out/quiet_bottom_v1/test.py <seal16> → RESULT.json"""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); ALPHA = SP["tests"]["alpha"]
sys.path[:0] = [H, f"{ROOT}/backend", f"{RO}/protocol_v2"]
import events
from book2 import block_bound, day_bound
t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
X = events.build(); st = X["st"]; tid, day, dstr, c, o = X["tid"], X["day"], X["dstr"], X["c"], X["o"]; N = len(tid); U = X["U"]
yr = np.asarray(st.year)[day]
atrq = np.asarray(st.dense_arr("C:atrq")).astype(int); band = np.asarray(st.dense_arr("C:band")).astype(int)
log("events built", {k: int(X[k].sum()) for k in ("H1", "H2", "C1", "C2")})
h20 = np.full(N, np.nan); ok = np.zeros(N, bool); ok[:-20] = (tid[20:] == tid[:-20]) & (o[1:-19] > 0)
h20[:-20] = np.where(ok[:-20], (c[20:] / np.where(o[1:-19] > 0, o[1:-19], 1) - 1) * 100, np.nan)
h20 = np.clip(h20, -95, 300)
uu = U & np.isfinite(h20) & (atrq >= 0) & (band >= 0)
k1 = day * 100 + band * 10 + atrq
A20 = h20 - pd.Series(h20[uu]).groupby(k1[uu]).mean().reindex(k1).to_numpy()
dsum = np.bincount(day[uu], h20[uu], minlength=len(dstr)); dcnt = np.bincount(day[uu], minlength=len(dstr))
endidx = np.full(N, 10 ** 9, dtype=np.int64); endidx[:-20] = np.where(tid[20:] == tid[:-20], day[20:], 10 ** 9)
def dix(lo, hi): return int(np.searchsorted(dstr, lo, "left")), int(np.searchsorted(dstr, hi, "right")) - 1
def win(lo, hi):
    a_, b_ = dix(lo, hi); return (day >= a_) & (day <= b_) & (endidx <= b_)
W = {w: win(*SP["windows"][w]) for w in ("MINE", "VERIFY", "HOLDOUT")}
cell = yr * 100 + band * 10 + atrq


def stats(arm, ctl):
    a = np.flatnonzero(arm & uu); cm_ = ctl & uu
    out = {"n": int(len(a)), "days": int(len(np.unique(day[a]))), "tickers": int(len(np.unique(tid[a])))}
    if len(a) < 30: return out, None
    an = np.bincount(day[a], minlength=len(dstr)); asum = np.bincount(day[a], h20[a], minlength=len(dstr))
    m20 = h20[a] - (dsum[day[a]] - asum[day[a]]) / np.maximum(dcnt[day[a]] - an[day[a]], 1)
    ce = pd.Series(A20[cm_]).groupby(cell[cm_]).mean().reindex(cell[a]).to_numpy(); kk = np.isfinite(ce)
    dvec = A20[a][kk] - ce[kk]
    out |= {"M20": round(float(m20.mean()), 3), "M20_median": round(float(np.median(m20)), 3), "raw": round(float(h20[a].mean()), 3),
            "raw_median": round(float(np.median(h20[a])), 3), "up%": round(float((h20[a] > 0).mean() * 100), 1),
            "A20": round(float(A20[a].mean()), 3), "D_ctrl": round(float(dvec.mean()), 3) if kk.any() else None, "ctrl_n": int(cm_.sum())}
    return out, {"m20": m20, "d": day[a], "dvec": dvec, "dd": day[a][kk], "tk": tid[a]}


RES = {"seal": SEAL, "tests": {}, "descriptive": {}}
for hn, arm, ctl in (("H1", X["H1"], X["C1"]), ("H2", X["H2"], X["C2"])):
    S = {w: stats(arm & W[w], ctl & W[w])[0] for w in W}
    P, V = stats(arm & (W["MINE"] | W["VERIFY"]), ctl & (W["MINE"] | W["VERIFY"]))
    stop = (S["MINE"].get("D_ctrl") is None) or S["MINE"]["D_ctrl"] < 0.19
    bb = block_bound(V["m20"], V["d"], ALPHA, side=1); db = day_bound(V["m20"], V["d"], ALPHA, side=1)
    bbd = block_bound(V["dvec"], V["dd"], ALPHA, side=1)
    yrs = pd.Series(V["m20"]).groupby(np.asarray(st.year)[V["d"]]).mean()
    if stop: vd = "STOP (first test)"
    elif P["M20"] >= 0.19 and bb > 0 and S["VERIFY"]["M20"] > 0 and P["days"] >= 200 and P["tickers"] >= 100: vd = "SUPPORTED"
    elif P["M20"] >= 0.095 and db > 0: vd = "WEAK"
    else: vd = "NULL"
    lab = "adds over the deep-fall control" if (P["D_ctrl"] or 0) >= 0.19 and bbd > 0 else "≈ control"
    RES["tests"][hn] = {"windows": S, "pooled": P | {"block_bound": round(bb, 3), "day_bound": round(db, 3), "D_block_bound": round(bbd, 3),
                        "years_pos": f"{int((yrs > 0).sum())}/{len(yrs)}", "max_year_share": round(float(yrs.abs().max() / yrs.abs().sum()), 2)},
                        "years": yrs.round(2).to_dict(), "VERDICT": vd, "label": lab}
    log(hn, vd, lab, {w: (S[w].get("M20"), S[w].get("D_ctrl"), S[w].get("n")) for w in S}, "pooled", P.get("M20"), P.get("D_ctrl"), "bb", round(bb, 3))
# ── descriptive ──
both = W["MINE"] | W["VERIFY"]; D = {}
prevL = np.r_[0, X["L"][:-1]]
for n_ in (1, 2, 3, 4, 5):
    m = X["deep"] & ~X["half"] & (X["L"] == n_) & X["tight"]
    D[f"dose_{n_}"] = {w: {k: v for k, v in stats(m & W[w], X["C1"] & W[w])[0].items() if k in ("n", "M20", "M20_median", "D_ctrl")} for w in ("MINE", "VERIFY", "HOLDOUT")}
D["control_C1"] = {w: {k: v for k, v in stats(X["C1"] & W[w], X["C1"] & W[w])[0].items() if k in ("n", "M20", "M20_median", "raw", "raw_median")} for w in W}
D["control_C2"] = {w: {k: v for k, v in stats(X["C2"] & W[w], X["C2"] & W[w])[0].items() if k in ("n", "M20", "M20_median", "raw", "raw_median")} for w in W}
eras = [("2004-07", "2004-01-01", "2007-12-31"), ("2008-12", "2008-01-01", "2012-12-31"), ("2013-17", "2013-01-01", "2017-12-31"), ("2018-21", "2018-01-01", "2021-12-31"), ("2022-26", "2022-01-01", "2026-11-30")]
for hn, arm, ctl in (("H1", X["H1"], X["C1"]), ("H2", X["H2"], X["C2"])):
    D[f"{hn}_eras"] = {nm: {k: v for k, v in stats(arm & win(lo, hi), ctl & win(lo, hi))[0].items() if k in ("n", "M20", "M20_median", "D_ctrl", "up%")} for nm, lo, hi in eras}
    D[f"{hn}_bands"] = {bn_: {k: v for k, v in stats(arm & both & (band == bi), ctl & both & (band == bi))[0].items() if k in ("n", "M20", "M20_median", "D_ctrl")} for bi, bn_ in enumerate(("band0", "band1", "band2"))}
    D[f"{hn}_holdout"] = RES["tests"][hn]["windows"]["HOLDOUT"]
# Coil-Floor overlap
F = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"); F = F[(F.setup == "🧊Coil-Floor") & (F.d.astype(str) <= "2021-09-30")]
Pf = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); Pf = Pf[Pf.codes.astype(str).str.contains("🧊CF") & (Pf.d.astype(str) >= "2021-10-01")]
CF = pd.concat([F[["ticker", "d"]], Pf[["ticker", "d"]]]); CF["d"] = CF.d.astype(str).str[:10]
key = pd.DataFrame({"ticker": X["sym"], "d": dstr[day]}); key["i"] = np.arange(N)
cf = np.zeros(N, bool); cf[key.merge(CF.drop_duplicates(), on=["ticker", "d"]).i.to_numpy()] = True
cf5 = cf.copy()
for k in range(1, 6): cf5[k:] |= cf[:-k] & (tid[k:] == tid[:-k])
for hn, arm, ctl in (("H1", X["H1"], X["C1"]), ("H2", X["H2"], X["C2"])):
    a = arm & uu & both
    D[f"{hn}_coilfloor"] = {"share_with_CF_t-5..t": round(float(cf5[a].mean() * 100), 1),
                            "with_CF": {k: v for k, v in stats(arm & both & cf5, ctl & both)[0].items() if k in ("n", "M20", "M20_median")},
                            "without_CF": {k: v for k, v in stats(arm & both & ~cf5, ctl & both)[0].items() if k in ("n", "M20", "M20_median")}}
RES["descriptive"] = D
RES["k_pass"] = sum(t["VERDICT"] == "SUPPORTED" for t in RES["tests"].values())
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("DONE", {h_: (t["VERDICT"], t["label"]) for h_, t in RES["tests"].items()})
