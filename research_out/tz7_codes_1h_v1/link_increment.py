"""Does the 1H picture known at the daily close add to STATE_ENGINE_V1 for identifying 1D pivots? (identification only, no outcome)
Rows: liquid 1D days joined to 1H with session low = daily low (data/day_link.parquet).
Baseline: STATE_ENGINE_V1 probabilities (frozen model, 1D fields p-3..p mapped through its cats.json).
1H features, all known at the daily close:
  S1  low_hour (1..7) × conf = label of the day-low bar if it is already confirmed (low_hour <= 4: 1H LL / 1H HL / not a pivot), else 'pending'
  S2  S1 + 1H RSI bucket, l5, volume of the day-low bar (its own close <= the daily close)
Targets: (a) 1D low pivot (LL or HL) vs rest · (b) LL vs HL among low pivots · (c) LL vs rest.
Same learner (HistGradientBoosting, categorical) with / without the 1H features; fitted on 2013-2016 (engine out of sample there),
tested on 2017-2021 and 2022-2026, AUC per year. Bar fixed before running: 'adds' = ΔAUC >= +0.01 in both test periods and Δ > 0 in >= 80 % of years.
v2 (2026-10-28, after review): 1D labels from OHLC with no code-window filter; exact low match; confirmation by the session's actual bar count;
S2 fields from the raw 1H bar (v1 joined windows/, whose existence depends on future bars); date-clustered bootstrap CI; strict-LL robustness target.
The bar is unchanged."""
import os, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); OUT = f"{H}/data"
SE = f"{RO}/state_engine_v1"
src = open(f"{RO}/tz7_codes_v1/export_full.py").read().split("# 1. full pivot table")[0]
exec(src)                                                    # stitched 1D frame: tk, D, FIELDS (text), shift(), log()
import joblib
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score
EC = json.load(open(f"{SE}/cats.json")); MDL = joblib.load(f"{SE}/model.joblib")

# ── 1. rows = day_link days; engine probabilities ──
DL = pd.read_parquet(f"{OUT}/day_link.parquet", columns=["ticker", "date", "era", "low_match", "d_low_t", "d_low_eq", "low_hour", "nbars", "confirmed_by_close",
                                                         "h_low_lab", "low_rsi", "low_l5", "low_vol"])
DL = DL[DL.low_match & (DL.date >= "2013-01-01")].reset_index(drop=True)
pos = pd.Series(np.arange(n), index=pd.MultiIndex.from_arrays([tk, D])); ix = pos.reindex(pd.MultiIndex.from_arrays([DL.ticker, DL.date])).to_numpy()
DL = DL[~np.isnan(ix)].reset_index(drop=True); ix = ix[~np.isnan(ix)].astype(np.int64); log("rows", len(DL))
cols = []
for k in EC["positions"]:
    for f in EC["fields"]:
        mp = {c_: i for i, c_ in enumerate(EC["cats"][f])}
        v = pd.Series(FIELDS[f]).map(mp).to_numpy(float)
        cols.append((v if k == 0 else shift(v, k, np.nan))[ix])
X0 = np.stack(cols, 1); del cols
P = np.zeros((len(X0), 5))
for a in range(0, len(X0), 1_000_000): P[a:a + 1_000_000] = MDL.predict_proba(X0[a:a + 1_000_000])
del X0; log("engine scored")
eps = 1e-6; lg = lambda p: np.log(np.clip(p, eps, 1 - eps) / (1 - np.clip(p, eps, 1 - eps)))
plow = P[:, 1] + P[:, 2]; E = np.stack([lg(plow), lg(P[:, 1]), lg(P[:, 2]), lg(P[:, 1] / np.maximum(plow, eps))], 1)

# ── 2. 1H features (v2: confirmation by the actual bar count of the session; low-bar fields from the raw 1H bar, so missingness
#      cannot depend on future bars) ──
conf = np.where(DL.confirmed_by_close, DL.h_low_lab.clip(lower=0), 3).astype(float)        # 0 not pivot, 1 1H LL, 2 1H HL, 3 pending
S1 = np.stack([DL.low_hour.clip(upper=7).to_numpy(float) - 1, conf], 1)
r_ = DL.low_rsi.to_numpy(float)
rb = np.select([r_ < 20, r_ < 30, r_ < 40, r_ < 50, r_ < 60, r_ < 70, r_ < 80], [0, 1, 2, 3, 4, 5, 6], 7).astype(float); rb[~np.isfinite(r_)] = np.nan
cod = lambda s_: pd.Series(s_).replace("", np.nan).astype("category").cat.codes.replace(-1, np.nan).to_numpy(float)   # vocabulary only, no target
S2 = np.concatenate([S1, np.stack([rb, cod(DL.low_l5), cod(DL.low_vol)], 1)], 1)
log("1H low-bar fields present", round(float(np.isfinite(rb).mean() * 100), 2), "% · confirmed by close", round(float(DL.confirmed_by_close.mean() * 100), 1), "%")

# ── 3. fit / test ──
yr = DL.date.str[:4].astype(int).to_numpy(); fit = yr <= 2016; t1 = (yr >= 2017) & (yr <= 2021); t2 = yr >= 2022
ty = DL.d_low_t.to_numpy()
TG = {"a_low_pivot": (np.ones(len(DL), bool), np.isin(ty, ["LL", "HL"])),
      "b_LL_vs_HL": (np.isin(ty, ["LL", "HL"]), ty == "LL"),
      "c_LL_vs_rest": (np.ones(len(DL), bool), ty == "LL"),
      "b2_strictLL_vs_HL": (np.isin(ty, ["LL", "HL"]) & ~((ty == "LL") & DL.d_low_eq.to_numpy()), ty == "LL")}      # equal lows removed
rng = np.random.default_rng(5)
def model(Xf, ncat):
    return HistGradientBoostingClassifier(max_iter=200, learning_rate=0.1, max_leaf_nodes=31, random_state=0,
                                          categorical_features=[False] * (Xf.shape[1] - ncat) + [True] * ncat)
R = {"rows": int(len(DL)), "bar": "ΔAUC >= +0.01 in 2017-21 and 2022-26 and Δ>0 in >= 80 % of years", "targets": {}}
for name, (sel, y) in TG.items():
    fi = np.flatnonzero(sel & fit); fi = fi if len(fi) <= 2_000_000 else np.sort(rng.choice(fi, 2_000_000, replace=False))
    r = {"n_fit": int(len(fi)), "base_rate_fit": round(float(y[fi].mean()), 4)}
    raw = (plow if name == "a_low_pivot" else P[:, 1] / np.maximum(plow, eps) if name.startswith("b") else P[:, 1])
    preds = {"engine_raw": raw}
    for nm, X, ncat in (("engine_refit", E, 0), ("engine+S1", np.concatenate([E, S1], 1), 2), ("engine+S2", np.concatenate([E, S2], 1), 5), ("S2_only", S2, 5)):
        mdl = model(X, ncat).fit(X[fi], y[fi]); p = np.zeros(len(DL))
        te = np.flatnonzero(sel & ~fit)
        for a in range(0, len(te), 2_000_000): p[te[a:a + 2_000_000]] = mdl.predict_proba(X[te[a:a + 2_000_000]])[:, 1]
        preds[nm] = p
    for per, msk in (("2017_21", t1), ("2022_26", t2)):
        m_ = sel & msk; r[per] = {k: round(float(roc_auc_score(y[m_], v[m_])), 4) for k, v in preds.items()}; r[per]["n"] = int(m_.sum())
    yrs = sorted(set(yr[sel & ~fit]))
    r["by_year_delta_S1"] = {int(Y): round(float(roc_auc_score(y[sel & (yr == Y)], preds["engine+S1"][sel & (yr == Y)]) - roc_auc_score(y[sel & (yr == Y)], preds["engine_refit"][sel & (yr == Y)])), 4) for Y in yrs}
    r["by_year_delta_S2"] = {int(Y): round(float(roc_auc_score(y[sel & (yr == Y)], preds["engine+S2"][sel & (yr == Y)]) - roc_auc_score(y[sel & (yr == Y)], preds["engine_refit"][sel & (yr == Y)])), 4) for Y in yrs}
    # date-clustered bootstrap of ΔAUC (resample trading dates with replacement, 300 draws), fast weighted AUC on a fixed sort order
    def wauc_prep(y_, p_):
        o = np.argsort(p_, kind="stable"); ps = p_[o]; g_ = np.r_[0, np.cumsum(ps[1:] != ps[:-1])]; return o, g_, y_[o]
    def wauc(prep, w):
        o, g_, yo = prep; wo = w[o]; G = g_[-1] + 1
        pos = np.bincount(g_, weights=wo * yo, minlength=G); neg = np.bincount(g_, weights=wo * (1 - yo), minlength=G)
        below = np.r_[0, np.cumsum(neg)[:-1]]; return float((pos * (below + 0.5 * neg)).sum() / (pos.sum() * neg.sum()))
    rng_b = np.random.default_rng(20261028)
    for per, msk in (("2017_21", t1), ("2022_26", t2)):
        m_ = np.flatnonzero(sel & msk); yy = y[m_].astype(float); dts, inv = np.unique(DL.date.to_numpy()[m_], return_inverse=True)
        preps = {k: wauc_prep(yy, preds[k][m_]) for k in ("engine_refit", "engine+S1", "engine+S2")}
        dS1, dS2 = [], []
        for _ in range(300):
            w = np.bincount(rng_b.integers(0, len(dts), len(dts)), minlength=len(dts))[inv].astype(float)
            a0 = wauc(preps["engine_refit"], w); dS1.append(wauc(preps["engine+S1"], w) - a0); dS2.append(wauc(preps["engine+S2"], w) - a0)
        r[per]["boot_dS1_95"] = [round(float(np.percentile(dS1, 2.5)), 4), round(float(np.percentile(dS1, 97.5)), 4)]
        r[per]["boot_dS2_95"] = [round(float(np.percentile(dS2, 2.5)), 4), round(float(np.percentile(dS2, 97.5)), 4)]
    for s in ("S1", "S2"):
        d1 = r["2017_21"][f"engine+{s}"] - r["2017_21"]["engine_refit"]; d2 = r["2022_26"][f"engine+{s}"] - r["2022_26"]["engine_refit"]
        share = np.mean([v > 0 for v in r[f"by_year_delta_{s}"].values()])
        r[f"verdict_{s}"] = {"d_2017_21": round(d1, 4), "d_2022_26": round(d2, 4), "years_positive": round(float(share), 2),
                             "adds": bool(d1 >= 0.01 and d2 >= 0.01 and share >= 0.8)}
    R["targets"][name] = r; log(name, json.dumps({k: r[k] for k in ("2017_21", "2022_26", "verdict_S1", "verdict_S2")}))
json.dump(R, open(f"{H}/link_increment_v2_RESULT.json", "w"), indent=1); log("done")
