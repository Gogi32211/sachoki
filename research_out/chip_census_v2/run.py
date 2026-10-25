"""CHIP_CENSUS_V2 — WVF + PEN chips as onset events (k=2), protocol of CHIP_CENSUS_V1. See spec.json. Research only.
usage: backend/.venv/bin/python research_out/chip_census_v1/run.py <seal16>"""
import os, sys, json, hashlib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); R = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from common import Book, edge_fires, ci_mean, ci_diff, window, MINE, VERIFY, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

SP = json.load(open(f"{H}/spec.json"))["chips"]
K = SP["k"]; LVL = 100 - 2 * 100 * 0.05 / K; NB = 5000
Bk = Book(seed=20261026); n = Bk.n; tk = Bk.tk; D = Bk.D
cols = ["beta_zone", "rtb_phase", "profile_category", "wyc_phase", "swing_type_3"] + SP["flags"]
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
X = a.execute(f"""SELECT ticker, {', '.join(cols)} FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
assert len(X) == n and (X.ticker.to_numpy() == tk).all()
same_prev = np.r_[False, tk[1:] == tk[:-1]]

chips = {}
for col in ("beta_zone", "rtb_phase", "profile_category", "wyc_phase"):
    v = X[col].fillna("").astype(str).to_numpy()
    for val in SP[col]:
        chips[f"{col}={val}"] = v == val
for f in SP["flags"]:
    chips[f] = X[f].fillna(0).to_numpy(float) > 0
sw = X.swing_type_3.fillna("").astype(str).to_numpy()
for val in SP["swing_confirmed"]:
    raw = sw == val
    conf = np.zeros(n, bool); src = np.flatnonzero(raw); dst = src + 3
    ok = (dst < n); ok[ok] = tk[dst[ok]] == tk[src[ok]]
    conf[dst[ok]] = True
    chips[f"swing={val}@t+3"] = conf
assert len(chips) == K, len(chips)

EF = edge_fires(); EF["i"] = Bk.index_of(EF.ticker, EF.d); EF = EF[EF.i.notna()]
edge = np.zeros(n, bool); edge[EF.i.astype(np.int64).to_numpy()] = True
el = np.flatnonzero(Bk.ok)
adj_el = Bk.adj(el); A = np.full(n, np.nan); A[el] = adj_el
log("eligible", len(el))


def boot(x, d, nb=NB, lvl=LVL):
    m = np.isfinite(x); x, d = x[m], d[m]
    if len(x) < 2:
        return [np.nan, np.nan, np.nan]
    days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix)
    I = Bk.rng.integers(0, len(days), (nb, len(days))); bb = s[I].sum(1) / w[I].sum(1); a_ = (100 - lvl) / 2
    return [round(float(x.mean()), 3), round(float(np.percentile(bb, a_)), 3), round(float(np.percentile(bb, 100 - a_)), 3)]


rows = {}
for name, on in chips.items():
    onset = on & ~(np.r_[False, on[:-1]] & same_prev)
    ev = np.flatnonzero(onset & Bk.ok)
    x = A[ev]; d = D[ev]; out = {"n_events": int(len(ev))}
    for nm, w in (("MINE", MINE), ("VERIFY", VERIFY)):
        m = window(d, w)
        out[nm] = boot(x[m], d[m], lvl=LVL if nm == "VERIFY" else 95) + [int(m.sum())]
    mv = window(d, VERIFY); y4 = d.astype("U4")
    out["years"] = {y: round(float(np.nanmean(x[mv & (y4 == y)])), 3) for y in ("2024", "2025", "2026") if (mv & (y4 == y)).any()}
    v, mi = out["VERIFY"], out["MINE"]; nv = v[3]
    yrs = list(out["years"].values())
    buy = bool(nv >= 300 and v[0] >= 1.0 and v[1] > 0 and mi[0] > 0 and sum(z > 0 for z in yrs) >= 2)
    veto = bool(nv >= 300 and v[0] <= -1.0 and v[2] < 0 and mi[0] < 0 and sum(z < 0 for z in yrs) >= 2)
    out["verdict"] = "BUY_CANDIDATE" if buy else "VETO_CANDIDATE" if veto else "NEUTRAL"
    # descriptive: inside Edge fires on the same day
    fe = np.flatnonzero(edge & Bk.ok); fv = fe[window(D[fe], VERIFY)]
    w_ = np.isin(fv, ev)
    out["in_edge_verify"] = ci_diff(Bk.rng, A[fv[w_]], D[fv[w_]], A[fv[~w_]], D[fv[~w_]]) + [int(w_.sum())] if w_.sum() > 50 else None
    bnd = Bk.band[ev]
    out["bands_verify"] = {lab: round(float(np.nanmean(x[mv & (bnd == b)])), 3) for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+")) if (mv & (bnd == b)).sum() > 30}
    rows[name] = out
    log(f"{name:28s} n={nv:6d} VERIFY {v[0]:+6.2f} [{v[1]:+6.2f},{v[2]:+6.2f}] MINE {mi[0]:+6.2f} yrs {out['years']} → {out['verdict']}")
RES = {"seal": SEAL, "k": K, "chips": rows,
       "buy_candidates": [k for k, v in rows.items() if v["verdict"] == "BUY_CANDIDATE"],
       "veto_candidates": [k for k, v in rows.items() if v["verdict"] == "VETO_CANDIDATE"]}
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
print(json.dumps({k: RES[k] for k in ("buy_candidates", "veto_candidates")}, indent=1))
