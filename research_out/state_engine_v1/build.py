"""STATE_ENGINE_V1 — the Market State Atlas as a compact, causal state output (descriptive; no outcome, no BUY/SELL).
Inputs per bar p: the 8 atlas fields (TZ, suffix, body/wk, gap/rng, l5, volume, RSI bucket, L) on bars p-3 .. p — all known at the
close of p. Labels (hindsight, for fitting only): 3-3 pivot type of p (LL / HL / HH / LH / none; an outside bar that is both is
labelled by its low side).
  · probabilities: HistGradientBoosting multi-class, fitted on era E1 (2003-2012) only; calibration checked out of era on E2
    (2013-2021, hist DB) and E3 (2022-2026, production) — reliability by decile, Brier, one-vs-rest AUC
  · rule axes from [p] / p-1 (no fitting): Stress, Regime, Participation, Volatility, Reclaim, Trend damage
Outputs: model.joblib, cats.json (field categories), RESULT.json (out-of-era calibration), engine.py (scorer)."""
import os, json, time
import joblib
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
src = open(f"{RO}/tz7_codes_v1/export_full.py").read().split("# 1. full pivot table")[0]
exec(src)                                     # stitched frame, FIELDS / CATS / IX / SH / labs / era / m (export_full head)
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score
NF = len(FN); KS = (-3, -2, -1, 0)
y_all = np.select([labs[0], labs[1], labs[2], labs[3]], [1, 2, 3, 4], 0).astype(np.int8)
CL = ["none", "LL", "HL", "HH", "LH"]
rng3 = np.random.default_rng(20261030)
def feats(ix): return np.stack([SH[(f, k)][ix] for k in KS for f in FN], 1).astype(float)
def sample(mask, k):
    idx = np.flatnonzero(mask); return np.sort(rng3.choice(idx, min(k, len(idx)), replace=False))
tr = sample(m & (era == "E1"), 3_000_000); v2 = sample(m & (era == "E2"), 1_500_000); v3 = sample(m & (era == "E3"), 1_500_000)
Xtr = feats(tr); Xtr[Xtr == 255] = np.nan
mdl = HistGradientBoostingClassifier(max_iter=300, learning_rate=0.1, max_leaf_nodes=63, categorical_features=list(range(Xtr.shape[1])), random_state=0)
mdl.fit(Xtr, y_all[tr]); log("fitted on E1", len(tr))
joblib.dump(mdl, f"{H}/model.joblib"); json.dump({"fields": FN, "positions": list(KS), "cats": CATS, "classes": CL}, open(f"{H}/cats.json", "w"), indent=1)
R = {"train": {"era": "E1 2003-2012", "n": int(len(tr))}, "eval": {}}
for nm, ix in (("E2_2013_2021", v2), ("E3_2022_2026", v3)):
    Xv = feats(ix); Xv[Xv == 255] = np.nan; P = mdl.predict_proba(Xv); y = y_all[ix]; r = {"n": int(len(ix))}
    for c in range(1, 5):
        yy = (y == c).astype(int); p = P[:, c]
        dec = pd.qcut(p, 10, labels=False, duplicates="drop")
        rel = pd.DataFrame({"p": p, "y": yy, "d": dec}).groupby("d").agg(pred=("p", "mean"), obs=("y", "mean"))
        r[CL[c]] = {"auc": round(float(roc_auc_score(yy, p)), 4), "brier": round(float(np.mean((p - yy) ** 2)), 5), "base_rate": round(float(yy.mean()), 4),
                    "top_decile_pred_obs": [round(float(rel.pred.iloc[-1]), 3), round(float(rel.obs.iloc[-1]), 3)],
                    "reliability": [[round(float(a), 4), round(float(b), 4)] for a, b in zip(rel.pred, rel.obs)]}
        hi = p >= 0.5
        r[CL[c]]["p>=0.5"] = {"share_of_bars": round(float(hi.mean()), 4), "observed": round(float(yy[hi].mean()), 3) if hi.any() else None}
    lo = (P[:, 1] + P[:, 2]); yl = np.isin(y, [1, 2]).astype(int)
    r["low_pivot_LL+HL"] = {"auc": round(float(roc_auc_score(yl, lo)), 4)}
    sel = np.isin(y, [1, 2]); r["LL_given_low"] = {"auc": round(float(roc_auc_score((y[sel] == 1).astype(int), P[sel, 1] / (P[sel, 1] + P[sel, 2]))), 4)}
    R["eval"][nm] = r; log(nm, {k: (v["auc"] if isinstance(v, dict) and "auc" in v else v) for k, v in r.items()})
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1)
