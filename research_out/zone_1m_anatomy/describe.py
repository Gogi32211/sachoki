"""ZONE_1M_ANATOMY step 2 — DESCRIPTIVE (not sealed): which 1m / daily features of a zone's first 10 sessions differ between
zones that later break UP vs DOWN? Reads ONLY zones measured 2004-01-02..2012-09-28 (MINE window, horizon inside 2012);
2013-26 labels are never read here so a later sealed test stays clean. No returns are read — the label is the break side.
Matching: every feature is demeaned within year × $-vol quintile × ATR quintile × position tercile (pos_tm) cells, so
'price already near the top' and liquidity/volatility do not count as information.
usage: backend/.venv/bin/python research_out/zone_1m_anatomy/describe.py"""
import os, json
import numpy as np, pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
import sys, duckdb
H = os.path.dirname(os.path.abspath(__file__)); rng = np.random.default_rng(20261124)
UNI = sys.argv[1] if len(sys.argv) > 1 else "liquid500"          # liquid500 | all
Z = pd.read_parquet(f"{H}/data/zones.parquet")
if UNI == "liquid500":   # point-in-time: top 500 Book21-liquid names by close × avg_vol_20d on d_tm (no survivor list)
    R = duckdb.connect().execute("""select sym, d, rank() over (partition by d order by close*avg_vol_20d desc) rk
        from read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet')
        where close >= 8 and close*avg_vol_20d >= 3e6 and d between '2004-01-01' and '2012-12-31'""").df()
    R["d"] = R.d.astype(str); R = R[R.rk <= 500]
    Z = Z.merge(R[["sym", "d"]].rename(columns={"d": "d_tm"}), on=["sym", "d_tm"], how="inner")
Z = Z[(Z.d_tm >= "2004-01-02") & (Z.d_tm <= "2012-09-28") & (Z.n1m >= 8)].copy()
lab_counts = Z.lab.value_counts().to_dict()
Z = Z.replace([np.inf, -np.inf], np.nan); Z = Z[Z.lab != 0].copy(); Z["up"] = (Z.lab == 1).astype(float); Z["yr"] = Z.d_tm.str[:4]
Z["dvq"] = Z.groupby("yr").dvol_tm.transform(lambda x: pd.qcut(x.rank(method="first"), 5, labels=False))
Z["pt"] = np.clip((Z.pos_tm * 3).astype(int), 0, 2)
Z["cell"] = Z.yr + "_" + Z.dvq.astype(str) + "_" + Z.aq.astype(str) + "_" + Z.pt.astype(str)
F1 = ["upv", "vwap", "fh", "lh", "rv", "rvol1m", "bmin", "tmin", "bx", "tx", "br30", "tr30", "spk"]
FD = ["clv", "dupv", "lows_slope", "box_atr", "pos_tm"]
days = Z.d_tm.to_numpy(); ud, di = np.unique(days, return_inverse=True)
rows = []
for f in F1 + FD:
    x = Z[f].astype(float); ok = np.isfinite(x)
    xc = x - x[ok].groupby(Z.cell[ok]).transform("mean")
    sd = x[ok].std()
    u = ok & (Z.up == 1); d_ = ok & (Z.up == 0)
    diff = xc[u].mean() - xc[d_].mean()
    # day-cluster bootstrap of the matched difference
    su = np.bincount(di[u], xc[u], len(ud)); nu = np.bincount(di[u], minlength=len(ud))
    sdn = np.bincount(di[d_], xc[d_], len(ud)); nd_ = np.bincount(di[d_], minlength=len(ud))
    bs = []
    for _ in range(500):
        I = rng.integers(0, len(ud), len(ud)); bs.append(su[I].sum() / max(nu[I].sum(), 1) - sdn[I].sum() / max(nd_[I].sum(), 1))
    lo, hi = np.percentile(bs, [2.5, 97.5])
    # P(UP) ladder by within-year quintile of the matched feature (residual P(UP) vs cell)
    res = Z.up - Z.up.groupby(Z.cell).transform("mean")
    q = xc[ok].groupby(Z.yr[ok]).transform(lambda s: pd.qcut(s.rank(method="first"), 5, labels=False))
    lad = (res[ok].groupby(q).mean() * 100).round(2).tolist()
    yrs = (xc[u].groupby(Z.yr[u]).mean() - xc[d_].groupby(Z.yr[d_]).mean())
    rows.append({"feature": f, "kind": "1m" if f in F1 else "daily", "n": int(ok.sum()), "UP_raw": round(x[u].mean(), 3), "DOWN_raw": round(x[d_].mean(), 3),
                 "matched_diff": round(diff, 3), "ci95": f"[{lo:.3f}, {hi:.3f}]", "effect_d": round(diff / sd, 3) if sd else None,
                 "years_same_sign": f"{int((np.sign(yrs) == np.sign(diff)).sum())}/{len(yrs)}",
                 "pUP_ladder_q1..q5_pp": lad, "q5_minus_q1_pp": round(lad[-1] - lad[0], 2) if len(lad) == 5 else None})
T = pd.DataFrame(rows).sort_values("effect_d", key=lambda s: -s.abs())
# multivariate: leave-one-year-out AUC, daily controls vs daily + 1m (cell-demeaned features + cell P(UP) as offset feature)
X = Z[F1 + FD].astype(float).copy()
for f in X:
    X[f] = X[f] - X[f].groupby(Z.cell).transform("mean")
gs = Z.up.groupby(Z.cell); X = X.fillna(0.0)
X["cellp"] = ((gs.transform("sum") - Z.up) / (gs.transform("size") - 1).clip(lower=1)).fillna(Z.up.mean())  # leave-one-out cell rate
auc = {}
for name, cols in (("cell only", ["cellp"]), ("cell + daily", ["cellp"] + FD), ("cell + daily + 1m", ["cellp"] + FD + F1), ("cell + 1m", ["cellp"] + F1)):
    pr = np.zeros(len(Z))
    for y in sorted(Z.yr.unique()):
        te = (Z.yr == y).to_numpy(); mu = X.loc[~te, cols].mean(); sg = X.loc[~te, cols].std().replace(0, 1)
        m = LogisticRegression(max_iter=500).fit(((X.loc[~te, cols] - mu) / sg).clip(-8, 8), Z.up[~te])
        pr[te] = m.predict_proba(((X.loc[te, cols] - mu) / sg).clip(-8, 8))[:, 1]
    auc[name] = round(roc_auc_score(Z.up, pr), 4)
out = {"window": "zones measured 2004-01-02..2012-09-28, n1m >= 8", "label_counts_incl_NONE": {str(k): int(v) for k, v in lab_counts.items()},
       "n_up": int(Z.up.sum()), "n_down": int((1 - Z.up).sum()), "days": int(len(ud)), "tickers": int(Z.ticker.nunique()),
       "base_pUP": round(Z.up.mean() * 100, 2), "features": T.to_dict("records"), "auc_leave_year_out": auc}
out["universe"] = UNI; json.dump(out, open(f"{H}/DESCRIBE_{UNI}.json", "w"), indent=1, default=str)
pd.set_option("display.width", 250); pd.set_option("display.max_colwidth", 60)
print({k: v for k, v in out.items() if k != "features"}); print(T.to_string(index=False))
