"""REACC_DRYUP_V1 test (same code as zone_dryup_v1/test.py; events.py = the re-accumulation mirror). usage: backend/.venv/bin/python research_out/zone_dryup_v1/test.py <seal16> → RESULT.json"""
import os, sys, json, hashlib, time
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
SP = json.load(open(f"{H}/spec.json")); ALPHA = SP["tests"]["alpha"]
sys.path[:0] = [H, f"{ROOT}/backend", f"{RO}/protocol_v2"]
import events
from book2 import block_bound, day_bound
t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
X = events.build(); st = X["st"]; tid, day, dstr, c, o = X["tid"], X["day"], X["dstr"], X["c"], X["o"]; N = len(tid); U = X["U"]; Z = X["Z"]
yrs_all = np.asarray(st.year); yr = yrs_all[day]
atrq = np.asarray(st.dense_arr("C:atrq")).astype(int); band = np.asarray(st.dense_arr("C:band")).astype(int)
log("flags built")


@njit(cache=False)
def brk(c, tid, bhi, blo):
    n = len(c); out = np.zeros(n, np.int8)
    for i in range(n - 20):
        if tid[i + 20] != tid[i] or not np.isfinite(bhi[i]): continue
        for j in range(i + 1, i + 21):
            if c[j] > bhi[i]: out[i] = 1; break
            if c[j] < blo[i]: out[i] = -1; break
    return out


B_ = brk(c, tid, X["bhi"], X["blo"])
h20 = np.full(N, np.nan); okh = np.zeros(N, bool); okh[:-20] = (tid[20:] == tid[:-20]) & (o[1:-19] > 0)
h20[:-20] = np.where(okh[:-20], (c[20:] / np.where(o[1:-19] > 0, o[1:-19], 1) - 1) * 100, np.nan); h20 = np.clip(h20, -95, 300)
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
up = (B_ == 1).astype(float); dn = (B_ == -1).astype(float)


def stats(arm, ctl):
    a = np.flatnonzero(arm & uu); cm_ = ctl & uu
    out = {"n": int(len(a)), "days": int(len(np.unique(day[a]))), "tickers": int(len(np.unique(tid[a])))}
    if len(a) < 30: return out, None
    an = np.bincount(day[a], minlength=len(dstr)); asum = np.bincount(day[a], h20[a], minlength=len(dstr))
    m20 = h20[a] - (dsum[day[a]] - asum[day[a]]) / np.maximum(dcnt[day[a]] - an[day[a]], 1)
    ce = pd.Series(A20[cm_]).groupby(cell[cm_]).mean().reindex(cell[a]).to_numpy(); kk = np.isfinite(ce)
    cu = pd.Series(up[cm_]).groupby(cell[cm_]).mean().reindex(cell[a]).to_numpy(); ku = np.isfinite(cu)
    cd = pd.Series(dn[cm_]).groupby(cell[cm_]).mean().reindex(cell[a]).to_numpy()
    dvec = A20[a][kk] - ce[kk]
    out |= {"M20": round(float(m20.mean()), 3), "M20_median": round(float(np.median(m20)), 3), "raw": round(float(h20[a].mean()), 3),
            "raw_median": round(float(np.median(h20[a])), 3), "up%": round(float((h20[a] > 0).mean() * 100), 1),
            "D_ctrl": round(float(dvec.mean()), 3) if kk.any() else None,
            "brk_up%": round(float(up[a].mean() * 100), 1), "brk_up%_exp": round(float(np.nanmean(cu[ku]) * 100), 1),
            "lift_up": round(float(up[a][ku].mean() / np.nanmean(cu[ku])), 3) if ku.any() else None,
            "brk_dn%": round(float(dn[a].mean() * 100), 1), "brk_dn%_exp": round(float(np.nanmean(cd[ku]) * 100), 1), "ctrl_n": int(cm_.sum())}
    return out, {"m20": m20, "d": day[a], "dvec": dvec, "dd": day[a][kk]}


RES = {"seal": SEAL, "tests": {}, "descriptive": {}}
both = W["MINE"] | W["VERIFY"]
for hn, key in (("H1", "one_INSIDE"), ("H2", "many_INSIDE"), ("H3", "one_ODD"), ("H4", "many_ODD")):
    arm = X[key]; ctl = X["C"]
    S = {w: stats(arm & W[w], ctl & W[w])[0] for w in W}
    P, V = stats(arm & both, ctl & both)
    m0 = S["MINE"]; stop = (m0.get("lift_up") or 0) < 1.10 and (m0.get("D_ctrl") if m0.get("D_ctrl") is not None else -9) < 0.19
    bb = block_bound(V["m20"], V["d"], ALPHA, side=1); db = day_bound(V["m20"], V["d"], ALPHA, side=1); bbd = block_bound(V["dvec"], V["dd"], ALPHA, side=1)
    yy = pd.Series(V["m20"]).groupby(yrs_all[V["d"]]).mean()
    if stop: vd = "STOP (first test)"
    elif P["M20"] >= 0.19 and bb > 0 and S["VERIFY"]["M20"] > 0 and P["days"] >= 200 and P["tickers"] >= 100: vd = "SUPPORTED"
    elif P["M20"] >= 0.095 and db > 0: vd = "WEAK"
    else: vd = "NULL"
    RES["tests"][hn] = {"arm": key, "windows": S, "pooled": P | {"block_bound": round(bb, 3), "day_bound": round(db, 3), "D_block_bound": round(bbd, 3),
                        "years_pos": f"{int((yy > 0).sum())}/{len(yy)}"}, "years": yy.round(2).to_dict(), "VERDICT": vd,
                        "label": ("adds over zone days" if (P["D_ctrl"] or 0) >= 0.19 and bbd > 0 else "≈ zone days")}
    log(hn, key, vd, {w: (S[w].get("lift_up"), S[w].get("M20"), S[w].get("D_ctrl"), S[w].get("n")) for w in S})
D = {}
D["zone_days_all"] = {w: {k: v for k, v in stats(Z & W[w], X["C"] & W[w])[0].items() if k in ("n", "M20", "M20_median", "raw", "raw_median", "brk_up%", "brk_dn%")} for w in W}
D["control_zone_days"] = {w: {k: v for k, v in stats(X["C"] & W[w], X["C"] & W[w])[0].items() if k in ("n", "M20", "M20_median", "brk_up%", "brk_dn%")} for w in W}
# backward: the 5 days before breakouts from a zone
q_any = X["q_INSIDE"] | X["q_ODD"]
prior5 = np.zeros(N, bool)
for k in range(1, 6): prior5[k:] |= q_any[:-k] & (tid[k:] == tid[:-k])
Zp = np.r_[False, Z[:-1] & (tid[1:] == tid[:-1])]
bhp = np.r_[np.nan, X["bhi"][:-1]]; blp = np.r_[np.nan, X["blo"][:-1]]
Bup = Zp & (c > bhp) & U; Bdn = Zp & (c < blp) & U
an = np.bincount(day[uu], minlength=len(dstr))
m20all = np.where(uu, h20 - dsum[day] / np.maximum(dcnt[day], 1), np.nan)
for wn, wm in (("MINE+VERIFY", both), ("HOLDOUT", W["HOLDOUT"])):
    good = Bup & wm & uu & (m20all > 0); bad = Bup & wm & uu & (m20all <= 0); dnb = Bdn & wm & uu; zd = Z & wm & uu
    D[f"backward_{wn}"] = {"quiet_bar_in_prior_5d_%": {"up-breakout worked": round(float(prior5[good].mean() * 100), 1), "up-breakout failed": round(float(prior5[bad].mean() * 100), 1),
                                                       "down-breakout": round(float(prior5[dnb].mean() * 100), 1), "all zone days": round(float(prior5[zd].mean() * 100), 1)},
                           "n": {"up worked": int(good.sum()), "up failed": int(bad.sum()), "down": int(dnb.sum()), "zone days": int(zd.sum())},
                           "up-breakout M20 with / without quiet prior5": [round(float(np.nanmean(m20all[Bup & wm & uu & prior5])), 3), round(float(np.nanmean(m20all[Bup & wm & uu & ~prior5])), 3)]}
eras = [("2004-07", "2004-01-01", "2007-12-31"), ("2008-12", "2008-01-01", "2012-12-31"), ("2013-17", "2013-01-01", "2017-12-31"), ("2018-21", "2018-01-01", "2021-12-31"), ("2022-26", "2022-01-01", "2026-11-30")]
for hn, key in (("H1", "one_INSIDE"), ("H2", "many_INSIDE"), ("H3", "one_ODD"), ("H4", "many_ODD")):
    D[f"{hn}_eras"] = {nm: {k: v for k, v in stats(X[key] & win(lo, hi), X["C"] & win(lo, hi))[0].items() if k in ("n", "M20", "M20_median", "lift_up", "D_ctrl")} for nm, lo, hi in eras}
    D[f"{hn}_bands"] = {bi: {k: v for k, v in stats(X[key] & both & (band == bi), X["C"] & both & (band == bi))[0].items() if k in ("n", "M20", "lift_up", "D_ctrl")} for bi in range(3)}
    D[f"{hn}_liquid500"] = {k: v for k, v in stats(X[key] & both & X["L5"], X["C"] & both & X["L5"])[0].items() if k in ("n", "M20", "M20_median", "lift_up", "D_ctrl")}
# Wyckoff TR overlap
tr = np.zeros(N, bool)
for nm in st.idx:
    if nm.startswith("T|🏛 TR|"):
        tr[st.atom_rows(nm)] = True
D["wyckoff_TR_share_of_zone_days_%"] = round(float(tr[Z & both].mean() * 100), 1)
D["wyckoff_TR_share_of_arms_%"] = {key: round(float(tr[X[key] & both].mean() * 100), 1) for key in ("one_INSIDE", "many_INSIDE", "one_ODD", "many_ODD")}
Z0 = json.load(open(f"{RO}/zone_dryup_v1/RESULT.json"))
D["side_by_side_ZONE_DRYUP_V1"] = {h_: {"after_fall_pooled": {k: Z0["tests"][h_]["pooled"].get(k) for k in ("M20", "lift_up", "D_ctrl")}} for h_ in Z0["tests"]}
RES["descriptive"] = D
RES["k_pass"] = sum(t["VERDICT"] == "SUPPORTED" for t in RES["tests"].values())
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("DONE", {h_: (t["VERDICT"], t["label"]) for h_, t in RES["tests"].items()})
