"""COIL_W_V1 — W volume family vs bar[2] / bar[3] as conditioners inside 🧊 Coil-Floor fires (spec.json).
usage: backend/.venv/bin/python research_out/coil_w_v1/run.py <seal16>"""
import os, sys, json, hashlib, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
sys.path.insert(0, os.path.join(RO, "hjw_ref_v1")); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import numpy as np, pandas as pd, duckdb
from port import port
from studio.db import UNIVERSE_PRIORITY_SQL as U

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261120); K = 28; LV = 100 * 0.05 / K
Q = "SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v, coalesce(t_sig,'') t, coalesce(z_sig,'') z, coalesce(l_sig,'') ls FROM bars"


def wframe(X):
    """W digit strings at k = 1 (our l_sig), 2, 3 and the 15-bar signature ending at the bar, for every row of X."""
    tk = X.ticker.to_numpy(); a = {k: X[k].to_numpy(float) for k in "ohlcv"}; out = {"W1": X.ls.str.replace("L", "", regex=False).to_numpy().astype(str)}
    roll = lambda x: pd.Series(x.astype(float)).rolling(15).sum().to_numpy()
    for k in (2, 3):
        code, w = port(a["o"], a["h"], a["l"], a["c"], a["v"], tk, k); w = np.char.replace(w.astype(str), "L", ""); cs = code.astype(str)
        bull, bear = np.char.startswith(cs, "H"), np.char.startswith(cs, "J"); has = lambda ch: np.char.find(w, ch) >= 0
        good = (bull & has("3")) | (bear & (has("5") | has("2"))); bad = (bull & has("1")) | (bear & has("6"))
        g, b = roll(good), roll(bad); cc = X.groupby("ticker", sort=False).cumcount().to_numpy()
        out[f"W{k}"] = w; out[f"SIG{k}"] = (cc >= 14) & (g >= 3) & (g >= b)
    return pd.DataFrame(out, index=pd.MultiIndex.from_arrays([X.ticker.to_numpy(), X.d.to_numpy()]))


def conds(W):
    C = {}
    for k in (2, 3):
        for dgt in "123456":
            C[f"W{k}_{dgt}"] = np.char.find(W[f"W{k}"].to_numpy().astype(str), dgt) >= 0
        C[f"SIG{k}"] = W[f"SIG{k}"].to_numpy().astype(bool)
    for dgt in "123456":
        C[f"L1_{dgt}"] = np.char.find(W["W1"].to_numpy().astype(str), dgt) >= 0
    return C


def boot(x, d, on, nb=5000):
    days, ix = np.unique(d, return_inverse=True); nd = len(days)
    s1, n1 = np.bincount(ix, x * on, nd), np.bincount(ix, on.astype(float), nd); s0, n0 = np.bincount(ix, x * ~on, nd), np.bincount(ix, (~on).astype(float), nd)
    I = rng.integers(0, nd, (nb, nd)); bb = s1[I].sum(1) / n1[I].sum(1) - s0[I].sum(1) / n0[I].sum(1)
    return bb


# ═════ hist ═════
X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute(
    f"{Q} WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date").fetchdf()
W = wframe(X); del X; log("W frame", len(W))
F = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_hist.parquet", columns=["setup", "ticker", "d", "adj"])
F = F[F.setup == "🧊Coil-Floor"].reset_index(drop=True); WF = W.reindex(pd.MultiIndex.from_arrays([F.ticker, F.d])); del W
okw = WF.W2.notna().to_numpy(); F = F[okw].reset_index(drop=True); WF = WF[okw]; log("coil-floor fires", len(F), "mean", round(float(F.adj.mean()), 3))
x = F.adj.to_numpy(); d = F.d.to_numpy(); y = d.astype("U4"); band = None; C = conds(WF)
R = {"seal": SEAL, "n_fires": len(F), "mean_all": round(float(x.mean()), 3), "cells": {}}
for nm, on in C.items():
    on = on.astype(bool); share = float(on.mean())
    if on.sum() < 50 or (~on).sum() < 50:
        R["cells"][nm] = {"share_on": round(share, 3), "verdict": "NO_DATA"}; continue
    diff = float(x[on].mean() - x[~on].mean()); bb = boot(x, d, on); sg = 1 if diff >= 0 else -1
    bc = float(np.percentile(bb, LV if sg > 0 else 100 - LV)); b95 = float(np.percentile(bb, 5 if sg > 0 else 95))
    yrs = {yy: round(float(x[(y == yy) & on].mean() - x[(y == yy) & ~on].mean()), 2) for yy in sorted(set(y)) if ((y == yy) & on).sum() >= 20 and ((y == yy) & ~on).sum() >= 20}
    ny = sum(sg * v > 0 for v in yrs.values())
    rec = {"share_on": round(share, 3), "n_on": int(on.sum()), "mean_on": round(float(x[on].mean()), 3), "mean_off": round(float(x[~on].mean()), 3),
           "diff": round(diff, 3), "bound_corr": round(bc, 3), "bound_95": round(b95, 3), "years": yrs, "years_sign": f"{ny}/{len(yrs)}"}
    if nm.startswith("L1_"):
        rec["verdict"] = "CONTROL"
    else:
        sup = abs(diff) >= 0.5 and sg * bc > 0 and ny >= 12 and 0.05 <= share <= 0.95
        rec["verdict"] = ("SUPPORTED_" + ("BOOST" if sg > 0 else "VETO")) if sup else ("WEAK" if (abs(diff) >= 0.3 and sg * b95 > 0) else "NULL")
    R["cells"][nm] = rec; log(f"{nm:7s} share {share:.3f} diff {diff:+.3f} bound {bc:+.3f} yrs {ny}/{len(yrs)} → {rec['verdict']}")
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str)

# ═════ holdout (production, descriptive) ═════
P = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True).execute(
    f"{Q} WHERE universe <> 'index' AND date >= DATE '2021-06-01' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date").fetchdf()
WP = wframe(P); del P
PF = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_prod.parquet", columns=["setup", "ticker", "d", "adj"]); PF = PF[PF.setup == "🧊Coil-Floor"].reset_index(drop=True)
WPF = WP.reindex(pd.MultiIndex.from_arrays([PF.ticker, PF.d])); ok = WPF.W2.notna().to_numpy(); PF, WPF = PF[ok].reset_index(drop=True), WPF[ok]
xp = PF.adj.to_numpy(); CP = conds(WPF); R["holdout"] = {"n_fires": len(PF), "mean_all": round(float(xp.mean()), 3)}
for nm, on in CP.items():
    on = on.astype(bool)
    if on.sum() >= 30 and (~on).sum() >= 30:
        R["holdout"][nm] = round(float(xp[on].mean() - xp[~on].mean()), 3)
log("HOLDOUT", R["holdout"]); json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("done")
