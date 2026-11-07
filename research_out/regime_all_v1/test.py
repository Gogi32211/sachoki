"""REGIME_ALL_V1 — the sealed test. usage: backend/.venv/bin/python research_out/regime_all_v1/test.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from scipy.stats import spearmanr, norm
from analytics.engine import Store, A as ADIR

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json"))
assert hashlib.sha256(open(f"{H}/data/regime_labels.parquet", "rb").read()).hexdigest()[:16] == "68b5e510baaa532a"
st = Store.get(); assert st.built == "2026-11-07T11:02:14", st.built
days = st.days; ND = len(days); year = st.year
L = pd.read_parquet(f"{H}/data/regime_labels.parquet").set_index("d").regime
GN = ["ANALOG", "STRESS", "BROAD"]
lab = pd.Series(days).map({**{d: GN.index(r) for d, r in L.items()}}).fillna(-1).to_numpy(np.int8)
di = lambda d: int(np.searchsorted(days, d))
WIN = SPEC["windows"]
wday = np.full(ND, -1, np.int8)                         # 0 MINE, 1 VERIFY, 2 HOLDOUT (purged)
for k, w in enumerate(("MINE", "VERIFY", "HOLDOUT_descriptive")):
    lo, hi = di(WIN[w][0]), int(np.searchsorted(days, WIN[w][1], side="right")) - 1
    wday[lo:max(lo, hi - 61) + 1] = k
H21 = np.flatnonzero((lab >= 0) & (days <= "2021-12-31"))          # labelled 2004-21 days (placebo calendar)
# episodes per regime on 2004-21 labelled days
EP = {}
for g in range(3):
    pos = np.flatnonzero(lab[H21] == g); eps = []; s = p = pos[0]
    for q in pos[1:]:
        if q - p > 20:
            eps.append((H21[s], H21[p])); s = q
        p = q
    eps.append((H21[s], H21[p])); EP[g] = eps
log("episodes", {GN[g]: len(EP[g]) for g in range(3)})
eid = np.full((3, ND), -1, np.int32)
for g in range(3):
    for j, (a, b) in enumerate(EP[g]):
        eid[g, a:b + 1] = j

elig = np.asarray(st.elig); Ab = st.Akind["book60"]; Mb = st.Mkind["book60"]; tid = st.tid; day = st.day
names = st.meta["names"]; cut21 = di("2021-07-01")
tw = json.load(open(os.path.join(ADIR, "twins.json")))["groups"]; drop = {n for g in tw for n in g[1:]}
AG = {}       # atom -> day aggregates (n, s, ss) float64 [ND,3]
TK = {}       # atom -> {(regime, window): ticker count}
PROD = {}     # prod-only atoms -> descriptive per regime 2021-07..2026
n_hist = n_prod = 0
for j, nm in enumerate(names):
    if nm.startswith(("P:", "C:")) or nm in drop or st.nrows[j] == 0:
        continue
    a = int(st.indptr[j]); r = np.asarray(st.rows[a:a + int(st.nrows[j])], np.int64)
    d = np.asarray(day[r]).astype(np.int64)
    pre = float((d < cut21).mean())
    x = np.asarray(Ab[r], np.float64); ok = elig[r] & np.isfinite(x) & (np.asarray(Mb[r]) >= 0) & (lab[d] >= 0)
    r, d, x = r[ok], d[ok], x[ok]
    if pre >= 0.5:
        if ((wday[d] == 0)).sum() < 30:
            continue
        n_hist += 1
        ag = np.zeros((ND, 3)); ag[:, 0] = np.bincount(d, minlength=ND); ag[:, 1] = np.bincount(d, x, ND); ag[:, 2] = np.bincount(d, x * x, ND)
        AG[nm] = ag
        t = np.asarray(tid[r]); g = lab[d]; w = wday[d]
        TK[nm] = {f"{gg}|{ww}": int(len(np.unique(t[(g == gg) & (w == ww)]))) for gg in range(3) for ww in (0, 1, 2)}
        TK[nm].update({f"{gg}|P": int(len(np.unique(t[(g == gg) & (w <= 1) & (w >= 0)]))) for gg in range(3)})
    elif pre < 0.05 and len(d) >= 200:
        n_prod += 1
        g = lab[d]; m = d >= cut21
        PROD[nm] = {GN[gg]: {"n": int(((g == gg) & m).sum()), "mean": round(float(x[(g == gg) & m].mean()), 3) if ((g == gg) & m).any() else None,
                             "days": int(len(np.unique(d[(g == gg) & m])))} for gg in range(3)}
        PROD[nm]["ALL"] = {"n": int(m.sum()), "mean": round(float(x[m].mean()), 3) if m.any() else None}
log("hist atoms", n_hist, "prod-only atoms", n_prod)
HN = sorted(AG); K = len(HN)
AGs = np.stack([AG[n] for n in HN])                  # [K, ND, 3]
del AG


def cell_means(labels, wsel):
    """means per (atom, regime) and all-regime mean, using day labels `labels` restricted to window code wsel."""
    out = np.full((K, 3), np.nan); nn = np.zeros((K, 3)); dd = np.zeros((K, 3)); allm = np.full(K, np.nan)
    wm = (wday == wsel) & (labels >= 0)
    tot_n = AGs[:, wm, 0].sum(1); tot_s = AGs[:, wm, 1].sum(1); allm = np.where(tot_n > 0, tot_s / np.maximum(tot_n, 1), np.nan)
    for g in range(3):
        m = wm & (labels == g)
        n_ = AGs[:, m, 0].sum(1); s_ = AGs[:, m, 1].sum(1)
        out[:, g] = np.where(n_ > 0, s_ / np.maximum(n_, 1), np.nan); nn[:, g] = n_; dd[:, g] = (AGs[:, m, 0] > 0).sum(1)
    return out, nn, dd, allm


def rho_of(labels):
    cm, nm_, dm, am = cell_means(labels, 0); cv, nv, dv, av = cell_means(labels, 1)
    good = ((nm_ >= 30) & (dm >= 15) & (nv >= 30) & (dv >= 15)).all(1)
    CM = (cm - am[:, None])[good].ravel(); CV = (cv - av[:, None])[good].ravel()
    return float(spearmanr(CM, CV).correlation), int(good.sum()), cm, cv, am, av, good


rho, n_at, cm, cv, am, av, good = rho_of(lab)
best_m = np.nanargmax(cm, 1); best_v = np.nanargmax(cv, 1); share_best = float((best_m == best_v)[good].mean())
log("G rho", round(rho, 4), "atoms", n_at, "best-regime replication", round(share_best, 3))
rng = np.random.default_rng(20261124); PR = []
nH = len(H21)
for b in range(200):
    sh = int(rng.integers(250, nH - 250)); L2 = np.full(ND, -1, np.int8); L2[H21] = lab[H21][(np.arange(nH) - sh) % nH]
    L2[lab >= 0] = np.where(days[lab >= 0] > "2021-12-31", lab[lab >= 0], L2[lab >= 0])
    PR.append(rho_of(L2)[0])
PR = np.array(PR); p_pl = float((PR >= rho).mean())
G = {"rho": round(rho, 4), "atoms": n_at, "cells": 3 * n_at, "placebo_p50": round(float(np.median(PR)), 4), "placebo_p95": round(float(np.percentile(PR, 95)), 4),
     "placebo_p": p_pl, "best_regime_replication": round(share_best, 3), "PASS": bool(rho > 0.05 and p_pl <= 0.05)}
log("G", G)

# per-cell pooled 2004-21 tests
rows = []
P = (wday == 0) | (wday == 1)
for i, nm in enumerate(HN):
    ag = AGs[i]
    for g in range(3):
        m = P & (lab == g); n_d = ag[m, 0]; s_d = ag[m, 1]; N_ = n_d.sum()
        if N_ < 30:
            continue
        mu = s_d.sum() / N_; se = np.sqrt(((s_d - mu * n_d) ** 2).sum()) / N_
        z = mu / se if se > 0 else 0.0
        mM = ag[(wday == 0) & (lab == g), 1].sum() / max(ag[(wday == 0) & (lab == g), 0].sum(), 1)
        nMM = ag[(wday == 0) & (lab == g), 0].sum(); nVV = ag[(wday == 1) & (lab == g), 0].sum()
        mV = ag[(wday == 1) & (lab == g), 1].sum() / max(nVV, 1)
        mH = ag[(wday == 2) & (lab == g), 1].sum() / max(ag[(wday == 2) & (lab == g), 0].sum(), 1) if ag[(wday == 2) & (lab == g), 0].sum() >= 30 else np.nan
        # episodes
        e = eid[g][m]; es = np.bincount(e[e >= 0], s_d[e >= 0], len(EP[g])); en = np.bincount(e[e >= 0], n_d[e >= 0], len(EP[g]))
        big = en >= 10; same = (np.sign(es[big]) == np.sign(mu)).sum(); nb = int(big.sum())
        allP = ag[P & (lab >= 0), 1].sum() / max(ag[P & (lab >= 0), 0].sum(), 1)
        rows.append({"atom": nm, "regime": GN[g], "n": int(N_), "days": int((n_d > 0).sum()), "tickers": TK[nm][f"{g}|P"], "mean": mu, "z": z,
                     "p": float(2 * norm.sf(abs(z))), "MINE": mM if nMM >= 1 else np.nan, "n_MINE": int(nMM), "VERIFY": mV if nVV >= 1 else np.nan, "n_VERIFY": int(nVV),
                     "HOLDOUT": mH, "atom_mean_2004_21": allP, "contrast": mu - allP, "episodes_same": f"{int(same)}/{nb}", "ep_share": same / nb if nb else 0.0})
C = pd.DataFrame(rows)
C = C.sort_values("p").reset_index(drop=True); mtests = len(C)
C["bh"] = C.p.to_numpy() <= 0.05 * (np.arange(mtests) + 1) / mtests
last = np.flatnonzero(C.bh.to_numpy()); C["bh"] = False
if len(last):
    C.loc[:last.max(), "bh"] = True
crit = C.bh & (C["mean"].abs() >= 0.5) & (np.sign(C.MINE) == np.sign(C["mean"])) & (np.sign(C.VERIFY) == np.sign(C["mean"])) & (C.ep_share >= 0.6) & (C.days >= 150) & (C.tickers >= 100)
C["label"] = np.where(~G["PASS"], "descriptive", np.where(crit, np.where(C["mean"] > 0, "BOOSTER", "VETO"), "null"))
C["label_if_routing"] = np.where(crit, np.where(C["mean"] > 0, "BOOSTER", "VETO"), "null")
log("cells", mtests, "BH pass", int(C.bh.sum()), "criteria pass", int(crit.sum()), C.label_if_routing.value_counts().to_dict())
for c in ("mean", "z", "MINE", "VERIFY", "HOLDOUT", "atom_mean_2004_21", "contrast", "ep_share"):
    C[c] = C[c].astype(float).round(3)
C.to_parquet(f"{H}/data/cells.parquet", index=False)
PD = pd.DataFrame([{"atom": k, **{f"{g}_{f}": v[g][f] for g in GN + ["ALL"] for f in ("n", "mean") if f in v[g]}} for k, v in PROD.items()])
PD.to_parquet(f"{H}/data/prod_only.parquet", index=False)
res = {"seal": SEAL, "G": G, "atoms_hist": K, "atoms_prod_only": len(PROD), "cells": mtests, "bh_pass": int(C.bh.sum()), "criteria_pass": int(crit.sum()),
       "labels": C.label.value_counts().to_dict(), "labels_if_routing": C.label_if_routing.value_counts().to_dict(),
       "top_if_routing": C[crit].sort_values("p").head(60)[["atom", "regime", "n", "days", "tickers", "mean", "MINE", "VERIFY", "HOLDOUT", "contrast", "episodes_same"]].to_dict("records")}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=float, ensure_ascii=False)
log("done", G["PASS"], res["labels_if_routing"])
