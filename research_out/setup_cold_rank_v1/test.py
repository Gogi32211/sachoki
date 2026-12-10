"""SETUP_COLD_RANK_V1 — sealed test: same-day COLD vs WARM setup fires. usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/setup_cold_rank_v1/test.py <seal16> > research_out/setup_cold_rank_v1/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
assert sha(f"{H}/data/pairs_hist.parquet") == "4d713624a27faccc" and sha(f"{H}/data/pairs_prod.parquet") == "58fefd406f81b290", "inputs changed"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
FT = SPEC["first_test_threshold"]; BAR = 0.19; ALPHA = SPEC["tests"]["alpha"]; MINEV = 20
rng = np.random.default_rng(SPEC["seed"])
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk
o, c = np.asarray(bk.o, float), np.asarray(bk.c, float)
idx = np.arange(n); ent = o[np.minimum(idx + 1, n - 1)]
j20 = idx + 20; g = j20 < bk.ends_of
h20 = np.full(n, np.nan); h20[g] = (c[j20[g]] / ent[g] - 1) * 100; h20[~bk.ok] = np.nan
def dmean(x, m):
    s = pd.Series(x[m]).groupby(D[m]).mean(); return s.reindex(D).to_numpy()
M20 = h20 - dmean(h20, bk.ok & np.isfinite(h20))
R60 = np.where(bk.ok, bk.R2, np.nan); M60 = R60 - dmean(R60, bk.ok & np.isfinite(R60))
dv = c * bk.B.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(np.where(bk.ok, dv, np.nan)).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
st_ = np.r_[np.nan, np.abs(np.diff(np.log(np.where(c > 0, c, np.nan))))]; st_[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
cb = np.r_[0, np.cumsum(np.nan_to_num(st_, nan=0) > 0.35)]
seam = lambda r: (cb[np.minimum(r + 22, n)] - cb[np.maximum(r - 20, 0)]) > 0
days = np.unique(D); NM = 23 * 12
M_D0 = np.array([np.searchsorted(days, f"{2004 + k // 12}-{k % 12 + 1:02d}-01") for k in range(NM + 1)])
def mon(rows):
    s = pd.Series(D[rows]); return (s.str[:4].astype(int).to_numpy() - 2004) * 12 + s.str[5:7].astype(int).to_numpy() - 1
log("frame ready")

def load(name):
    P = pd.read_parquet(f"{H}/data/pairs_{name}.parquet"); r = P.row.to_numpy(np.int64)
    k = bk.ok[r] & np.isfinite(M20[r]) & ~seam(r); P = P[k].reset_index(drop=True)
    codes = sorted(P.code.unique()); ci = pd.Categorical(P.code, categories=codes).codes.astype(np.int64)
    r = P.row.to_numpy(np.int64); ru, rinv = np.unique(r, return_inverse=True)
    di_u = np.searchsorted(days, D[ru]); cell = di_u.astype(np.int64) * 15 + bk.band[ru] * 5 + bk.aq(ru)
    S = {"codes": codes, "ci": ci, "r": r, "mi": mon(r), "ru": ru, "rinv": rinv, "di_u": di_u, "cell": cell, "cellday": di_u.astype(np.int64) * 15}
    log(f"{name}: pairs {len(P)} | codes {len(codes)} | ticker-days {len(ru)}")
    return S

def states(S, y, L, m_from=0, m_to=NM):
    """COLD (1) / WARM (0) / none (−1) per code × month."""
    out = np.full((len(S["codes"]), NM), -1, np.int8)
    for j in range(len(S["codes"])):
        rr = np.unique(S["r"][S["ci"] == j]); v = y[rr]; ok = np.isfinite(v); rr, v = rr[ok], v[ok]
        di = np.searchsorted(days, D[rr]); ma = np.searchsorted(days, D[np.minimum(rr + 20, n - 1)])
        o_ = np.argsort(di, kind="stable"); di, ma, v = di[o_], ma[o_], v[o_]
        for m in range(max(L, m_from), m_to):
            a0 = np.searchsorted(di, M_D0[m - L]); a1 = np.searchsorted(di, M_D0[m]); sel = ma[a0:a1] < M_D0[m]
            if sel.sum() >= MINEV:
                out[j, m] = 1 if v[a0:a1][sel].mean() <= 0 else 0
    return out

def classify(S, ST):
    st = ST[S["ci"], S["mi"]]; nu = len(S["ru"])
    nc = np.bincount(S["rinv"], st == 1, nu); nw = np.bincount(S["rinv"], st == 0, nu)
    return np.where((nc > 0) & (nw == 0), 1, np.where((nw > 0) & (nc == 0), 0, -1)).astype(np.int8)

def day_delta(S, cls, y, wmask, cellkey="cell"):
    yu = y[S["ru"]]; e = (cls >= 0) & wmask & np.isfinite(yu)
    cu, ci = np.unique(S[cellkey][e], return_inverse=True); cl = cls[e]; yy = yu[e]
    sc = np.bincount(ci, yy * (cl == 1), len(cu)); cc = np.bincount(ci, cl == 1, len(cu))
    sw = np.bincount(ci, yy * (cl == 0), len(cu)); cw = np.bincount(ci, cl == 0, len(cu))
    both = (cc > 0) & (cw > 0)
    if not both.any(): return np.array([]), np.array([]), {}
    cd = sc[both] / cc[both] - sw[both] / cw[both]; dd, di = np.unique(cu[both] // 15, return_inverse=True)
    dayD = np.bincount(di, cd) / np.bincount(di)
    info = {"fires_cold": int((cl == 1).sum()), "fires_warm": int((cl == 0).sum()), "cells_both": int(both.sum()),
            "cold_mean_M": round(float(yy[cl == 1].mean()), 3), "warm_mean_M": round(float(yy[cl == 0].mean()), 3),
            "all_classified_mean_M": round(float(yy.mean()), 3)}
    return days[dd], dayD, info

def summarize(dd, dayD, info, bounds=False):
    if len(dayD) == 0: return {"days": 0}
    yrs = pd.Series(dayD).groupby(pd.Series(dd).str[:4].to_numpy()).mean()
    out = {"delta": round(float(dayD.mean()), 3), "median_dayD": round(float(np.median(dayD)), 3), "days": int(len(dayD)),
           "years_pos": f"{int((yrs > 0).sum())}/{len(yrs)}", "yearly": {k: round(float(v), 3) for k, v in yrs.items()}, **info}
    if bounds:
        out["block_bound"] = round(block_bound(dayD, dd, ALPHA), 3); out["day_bound"] = round(day_bound(dayD, dd, ALPHA), 3)
    return out

res = {"seal": SEAL, "main": {}, "descriptive": {}}
Hs = load("hist")
W = {w: bk.in_window(Hs["ru"], *WIN[w]) for w in ("MINE", "VERIFY")}
ST = states(Hs, M20, 12); CL = classify(Hs, ST)
log("hist classes", {k: int((CL == v).sum()) for k, v in (("COLD", 1), ("WARM", 0), ("excluded", -1))},
    "| COLD share of stated code-months", round(float((ST == 1).sum() / max((ST >= 0).sum(), 1)), 3))
MAIN = {}
for w in W:
    dd, dD, inf = day_delta(Hs, CL, M20, W[w]); MAIN[w] = summarize(dd, dD, inf, bounds=True)
    log(f"{w:6s} Δ {MAIN[w]['delta']:+.3f} (median {MAIN[w]['median_dayD']:+.3f}) | days {MAIN[w]['days']} | yrs + {MAIN[w]['years_pos']} | bb {MAIN[w]['block_bound']} db {MAIN[w]['day_bound']}"
        f" | COLD {inf['fires_cold']} {inf['cold_mean_M']:+.3f} vs WARM {inf['fires_warm']} {inf['warm_mean_M']:+.3f} | yearly {MAIN[w]['yearly']}")
stop = MAIN["MINE"]["delta"] < FT; v = MAIN["VERIFY"]; yp = int(v["years_pos"].split("/")[0])
if stop: verdict = "STOP (first test)"
elif v["delta"] >= BAR and v["block_bound"] > 0 and v["days"] >= 200 and yp >= 6: verdict = "SUPPORTED"
elif v["delta"] >= BAR / 2 and v["day_bound"] > 0: verdict = "WEAK"
else: verdict = "NULL"
MAIN["first_test_STOP"] = bool(stop); MAIN["VERDICT"] = verdict; res["main"] = MAIN
log("VERDICT", verdict)

# placebo: circular shift of the state series inside the hist decision months (2005-01 … 2021-09)
m_lo, m_hi = 12, (2021 - 2004) * 12 + 9; span = m_hi - m_lo
pl = {w: [] for w in W}
for _ in range(1000):
    k = int(rng.integers(12, span - 12)); SS = ST.copy(); SS[:, m_lo:m_hi] = np.roll(ST[:, m_lo:m_hi], k, axis=1)
    cl_ = classify(Hs, SS)
    for w in W:
        _, dD, _ = day_delta(Hs, cl_, M20, W[w]); pl[w].append(float(dD.mean()) if len(dD) else np.nan)
DS = res["descriptive"]
DS["placebo (circular shift, 1000)"] = {w: {"p95": round(float(np.nanpercentile(pl[w], 95)), 3), "mean": round(float(np.nanmean(pl[w])), 3),
                                            "observed_pct": round(float((np.array(pl[w]) < MAIN[w]["delta"]).mean() * 100), 1)} for w in W}
log("placebo", DS["placebo (circular shift, 1000)"])
# descriptive variants (hist)
for lab, kw in (("same day only (no band × ATR cell)", dict(cellkey="cellday")),):
    DS[lab] = {w: summarize(*day_delta(Hs, CL, M20, W[w], **kw)) for w in W}
    log(lab, {w: (z.get("delta"), z.get("years_pos")) for w, z in DS[lab].items()})
LH = L500[Hs["ru"]]
DS["liquid-500 fires only"] = {w: summarize(*day_delta(Hs, CL, M20, W[w] & LH)) for w in W}
log("liquid-500", {w: (z.get("delta"), z.get("days"), z.get("years_pos")) for w, z in DS["liquid-500 fires only"].items()})
DS["Book60 outcome"] = {w: summarize(*day_delta(Hs, CL, M60, W[w])) for w in W}
log("Book60", {w: (z.get("delta"), z.get("years_pos")) for w, z in DS["Book60 outcome"].items()})
for L in (6, 24):
    cl_ = classify(Hs, states(Hs, M20, L))
    DS[f"L={L}"] = {w: summarize(*day_delta(Hs, cl_, M20, W[w])) for w in W}
    log(f"L={L}", {w: (z.get("delta"), z.get("years_pos")) for w, z in DS[f"L={L}"].items()})

# PROD 2022-26, descriptive
Ps = load("prod"); WP = D[Ps["ru"]] >= WIN["PROD"][0]
STp = states(Ps, M20, 12, m_from=(2022 - 2004) * 12 + 9); CLp = classify(Ps, STp)
DS["PROD day-level Δ"] = summarize(*day_delta(Ps, CLp, M20, WP), bounds=True)
z = DS["PROD day-level Δ"]; log("PROD day-level", {k_: z.get(k_) for k_ in ("delta", "days", "years_pos", "block_bound", "day_bound", "fires_cold", "fires_warm", "cold_mean_M", "warm_mean_M", "yearly")})
# month-level version + total-preserving permutation null
yu = M20[Ps["ru"]]; cm = pd.Series(yu).groupby(Ps["cell"]).transform("mean").to_numpy(); adj_u = yu - cm   # cell-adjusted over all prod ticker-days
adj = adj_u[Ps["rinv"]]; nC = len(Ps["codes"])
CS = np.zeros((nC, NM)); CN = np.zeros((nC, NM)); np.add.at(CS, (Ps["ci"], Ps["mi"]), adj); np.add.at(CN, (Ps["ci"], Ps["mi"]), 1)
p_lo, p_hi = (2021 - 2004) * 12 + 8, (2026 - 2004) * 12 + 9          # 2021-09 … 2026-09 (exclusive end)
w_lo = (2022 - 2004) * 12 + 9
def month_delta(CS_, CN_):
    vals = []
    for m in range(w_lo, p_hi):
        ts = CS_[:, m - 13:m - 1].sum(1); tn = CN_[:, m - 13:m - 1].sum(1); st = np.where(tn >= MINEV, np.where(ts / np.maximum(tn, 1) <= 0, 1, 0), -1)
        cur = CN_[:, m] > 0; mean_m = np.where(cur, CS_[:, m] / np.maximum(CN_[:, m], 1), np.nan)
        a, b = cur & (st == 1), cur & (st == 0)
        if a.any() and b.any(): vals.append(np.nanmean(mean_m[a]) - np.nanmean(mean_m[b]))
    return float(np.mean(vals)) if vals else np.nan, len(vals)
obs, nmo = month_delta(CS, CN)
perm = []
for _ in range(1000):
    CS_, CN_ = CS.copy(), CN.copy()
    for j in range(nC):
        p = rng.permutation(np.arange(p_lo, p_hi)); CS_[j, p_lo:p_hi] = CS[j, p]; CN_[j, p_lo:p_hi] = CN[j, p]
    perm.append(month_delta(CS_, CN_)[0])
perm = np.array(perm)
DS["PROD month-level Δ vs total-preserving permutation"] = {"observed": round(obs, 3), "months": nmo, "perm_mean (selection-induced part)": round(float(np.nanmean(perm)), 3),
    "perm_p95": round(float(np.nanpercentile(perm, 95)), 3), "observed_minus_perm_mean": round(obs - float(np.nanmean(perm)), 3),
    "observed_pct": round(float((perm < obs).mean() * 100), 1)}
log("PROD month-level", DS["PROD month-level Δ vs total-preserving permutation"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
