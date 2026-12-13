"""POST-HOC descriptive (user 2026-12-13: "the runaways without a retest — what happened on the bars the WEEK BEFORE the break").
Same events as TL_RETEST_V1 (╲ line up-breaks) / BOX_RETEST_PATH_V1 (▭ up-exits): status NONE (runaway: no retest, no fail in 20
bars) vs RETEST vs FAIL. Only bars b−5 … b (b = break bar) are described — all known at the break close. Nothing here is a
verdict; every period (2004-26) has been seen by the parent studies, so any rule found needs a NEW sealed / forward test.
Distance above the level at the break close (brk_dist) already separates NONE (AUC ~0.69), so every pre-week number is also
given INSIDE brk_dist quintiles ("beyond distance").
usage (repo root): backend/.venv/bin/python research_out/tl_retest_v1/preweek_desc.py tl|box"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from sklearn.metrics import roc_auc_score  # noqa: E402
import lightgbm as lgb  # noqa: E402

KIND = sys.argv[1] if len(sys.argv) > 1 else "tl"
SD = {"tl": f"{RO}/tl_retest_v1", "box": f"{RO}/box_retest_path_v1"}[KIND]
LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
bk = Book21(first="2004-01-02", last="2026-10-28"); M2 = bk.market_excess(); R2 = bk.R2
o, h, l, c = bk.o, bk.h, bk.l, bk.c
atr = bk.B.atr_14.to_numpy(float); vol = bk.B.volume.to_numpy(float); av20 = bk.B.avg_vol_20d.to_numpy(float); rsi = bk.rsi
E = pd.read_parquet(f"{SD}/data/events.parquet")
b = E.row_b.to_numpy()
E = E[(b - 6 >= bk.starts[np.searchsorted(bk.starts, b, side="right") - 1])].reset_index(drop=True); b = E.row_b.to_numpy()
ok = bk.ok[b] & np.isfinite(M2[b])
E["M2_E1"] = np.where(ok, M2[b], np.nan); E["R2_E1"] = np.where(ok, R2[b], np.nan)
E["win"] = np.where(bk.in_window(b, "2004-01-02", "2012-12-31"), "MINE", np.where(bk.in_window(b, "2013-01-02", "2021-12-31"), "VERIFY",
                    np.where(bk.in_window(b, "2022-01-03", "2026-10-28"), "HOLDOUT", "")))
print(KIND, "events", len(E), "lake row == frame row:", float((E.lk_b == E.row_b).mean()), flush=True)


def level(rows):
    """the broken level at frame rows `rows` (one column per event)."""
    if KIND == "tl":
        return E.line_v.to_numpy()[:, None] - E.line_s.to_numpy()[:, None] * (rows - E.piv_row.to_numpy()[:, None])
    return np.repeat(E.ceil.to_numpy()[:, None], rows.shape[1], axis=1)


K = np.arange(-5, 1)                                   # b−5 … b
R = b[:, None] + K[None, :]
lev = level(R); A = atr[R]
day = {
    "ret_%": (c[R] / c[R - 1] - 1) * 100,
    "vol_x": vol[R] / av20[b - 6][:, None],            # volume vs the 20-day average BEFORE the week (the week does not inflate it)
    "clv": np.where(h[R] > l[R], (c[R] - l[R]) / np.maximum(h[R] - l[R], 1e-12), 0.5),
    "range_atr": (h[R] - l[R]) / A,
    "dist_atr": (c[R] - lev) / A,                     # close vs the level (negative = below)
    "rsi": rsi[R],
}
W = slice(0, 5)                                         # the 5 pre-week bars (b−5 … b−1)
wk = pd.DataFrame({
    "w_ret_%": (c[b - 1] / c[b - 6] - 1) * 100,
    "w_ret_atr": (c[b - 1] - c[b - 6]) / atr[b - 1],
    "w_up_days": (day["ret_%"][:, W] > 0).sum(1),
    "w_vol_x": np.nanmean(day["vol_x"][:, W], 1),
    "w_vol_build": np.nanmean(day["vol_x"][:, 3:5], 1) / np.maximum(np.nanmean(day["vol_x"][:, 0:3], 1), 1e-9),
    "w_clv": day["clv"][:, W].mean(1),
    "w_range_atr": day["range_atr"][:, W].mean(1),
    "w_dist_last": day["dist_atr"][:, 4],
    "w_dist_min": day["dist_atr"][:, W].min(1),
    "w_near_days": ((day["dist_atr"][:, W] > -0.5) & (day["dist_atr"][:, W] <= 0)).sum(1),
    "w_probes": ((h[R][:, W] > lev[:, W]) & (c[R][:, W] <= lev[:, W])).sum(1),
    "w_worst_day_%": day["ret_%"][:, W].min(1),
    "w_best_day_%": day["ret_%"][:, W].max(1),
    "w_rsi_last": day["rsi"][:, 4],
    "w_rsi_chg": day["rsi"][:, 4] - rsi[b - 6],
    "w_atrp": atr[b - 1] / c[b - 1] * 100,
    "brk_dist": E.brk_dist.to_numpy(float), "brk_vol": E.brk_vol.to_numpy(float),
})
for k_ in wk:
    E[k_] = wk[k_].to_numpy()
y_all = (E.status == "NONE").to_numpy()
dq = pd.qcut(E.brk_dist.rank(method="first"), 5, labels=False).to_numpy()   # brk_dist quintiles (all events)
E["dq"] = dq

OUT = {"kind": KIND, "n": int(len(E)), "status_share": E.status.value_counts(normalize=True).round(3).to_dict(), "note":
       "POST-HOC descriptive; all windows seen by the parent study; 'beyond distance' = inside brk_dist quintiles"}

# 1) the week, bar by bar (medians, 2004-21)
m21 = E.win.isin(["MINE", "VERIFY"]).to_numpy()
tab = {}
for nm, M in day.items():
    tab[nm] = {s: [round(float(np.nanmedian(M[m21 & (E.status == s).to_numpy(), j])), 3) for j in range(len(K))] for s in ("NONE", "RETEST", "FAIL")}
OUT["bars_b-5_to_b_median_2004_21"] = {"k": K.tolist(), **tab}


def auc(y, v):
    m = np.isfinite(v)
    return float(roc_auc_score(y[m], v[m])) if m.sum() > 200 and 0 < y[m].mean() < 1 else np.nan


def auc_within(y, v, g):
    """AUC inside each brk_dist quintile, weighted by size → what the feature says BEYOND distance."""
    a, w = [], []
    for q in np.unique(g):
        m = g == q
        x = auc(y[m], v[m])
        if x == x:
            a.append(x); w.append(m.sum())
    return float(np.average(a, weights=w)) if a else np.nan


# 2) week features: medians by status + AUC(NONE vs rest), raw and beyond distance, per window
feat = {}
for f in wk.columns:
    v = E[f].to_numpy(float)
    r = {s: round(float(np.nanmedian(v[m21 & (E.status == s).to_numpy()])), 3) for s in ("NONE", "RETEST", "FAIL")}
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        m = (E.win == w).to_numpy()
        r[f"AUC_{w}"] = round(auc(y_all[m], v[m]), 3)
        if f != "brk_dist":
            r[f"AUCq_{w}"] = round(auc_within(y_all[m], v[m], dq[m]), 3)
    feat[f] = r
OUT["week_features"] = dict(sorted(feat.items(), key=lambda kv: -abs(np.nan_to_num(kv[1].get("AUCq_VERIFY", kv[1]["AUC_VERIFY"])) - 0.5)))

# 3) Superchart marks ANY day in b−5 … b−1: share in NONE vs rest, and observed/expected NONE inside distance quintiles
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; fam = meta["family"]; cov = meta["coverage"]
keep = [i for i, nm in enumerate(names) if nm not in meta["dense"] and cov.get(nm, {}).get("hist") and not str(fam[i]).startswith("〰 FURIE")]
indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64); rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")
lb = E.lk_b.to_numpy()
mk = []
base_q = pd.Series(y_all).groupby([E.win.to_numpy(), dq]).mean()
for j in keep:
    a0 = indptr[j]; ar = np.sort(np.asarray(rows_all[a0:a0 + nrows[j]]))
    if len(ar) == 0:
        continue
    hit = np.zeros(len(lb), bool)
    for off in range(1, 6):
        q = lb - off; ix = np.minimum(np.searchsorted(ar, q), len(ar) - 1); hit |= ar[ix] == q
    if not (0.03 <= hit[m21].mean() <= 0.6):
        continue
    row = {"mark": names[j], "family": str(fam[j]), "share_NONE": round(float(hit[m21 & y_all].mean()), 3), "share_rest": round(float(hit[m21 & ~y_all].mean()), 3)}
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        m = (E.win == w).to_numpy() & hit
        if m.sum() < 150:
            row[f"oe_{w}"] = None; continue
        exp = base_q.reindex(pd.MultiIndex.from_arrays([E.win.to_numpy()[m], dq[m]])).to_numpy()
        row[f"oe_{w}"] = round(float(y_all[m].mean() / np.nanmean(exp)), 3)    # 1.10 = 10 % more runaways than distance predicts
    mk.append(row)
mk = [r for r in mk if r["oe_MINE"] and r["oe_VERIFY"]]
same = [r for r in mk if (r["oe_MINE"] - 1) * (r["oe_VERIFY"] - 1) > 0 and min(abs(r["oe_MINE"] - 1), abs(r["oe_VERIFY"] - 1)) >= 0.08]
same.sort(key=lambda r: -min(abs(r["oe_MINE"] - 1), abs(r["oe_VERIFY"] - 1)))
OUT["marks_tested"] = len(mk)
OUT["marks_same_side_MINE_VERIFY_beyond_distance_ge8pct"] = same[:30]

# 4) does the week add to distance? LightGBM on MINE (distance + week features), AUC on VERIFY / HOLDOUT vs distance alone
cols = list(wk.columns)
X = E[cols].astype(float).to_numpy(); yy = y_all.astype(int)
mM, mV, mH = (E.win == "MINE").to_numpy(), (E.win == "VERIFY").to_numpy(), (E.win == "HOLDOUT").to_numpy()
clf = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.03, num_leaves=15, min_child_samples=80, subsample=0.8, subsample_freq=1,
                         colsample_bytree=0.8, random_state=20261124, verbose=-1)
clf.fit(X[mM], yy[mM]); p = clf.predict_proba(X)[:, 1]
d_only = E.brk_dist.to_numpy(float)
OUT["model"] = {"AUC_week+dist_VERIFY": round(auc(y_all[mV], p[mV]), 3), "AUC_week+dist_HOLDOUT": round(auc(y_all[mH], p[mH]), 3),
                "AUC_dist_only_VERIFY": round(auc(y_all[mV], d_only[mV]), 3), "AUC_dist_only_HOLDOUT": round(auc(y_all[mH], d_only[mH]), 3)}
clf2 = lgb.LGBMClassifier(**clf.get_params()); cw = [i for i, f in enumerate(cols) if f not in ("brk_dist", "brk_vol")]
clf2.fit(X[mM][:, cw], yy[mM]); p2 = clf2.predict_proba(X[:, cw])[:, 1]
OUT["model"]["AUC_week_only_VERIFY"] = round(auc(y_all[mV], p2[mV]), 3); OUT["model"]["AUC_week_only_HOLDOUT"] = round(auc(y_all[mH], p2[mH]), 3)
imp = pd.Series(clf.booster_.feature_importance("gain"), index=cols).sort_values(ascending=False)
OUT["model"]["gain_share"] = (imp / imp.sum()).head(8).round(3).to_dict()
qs = np.quantile(p[mM], [0.2, 0.4, 0.6, 0.8]); E["pq"] = np.searchsorted(qs, p)
res = {}
for w, m in (("VERIFY", mV), ("HOLDOUT", mH)):
    G = E[m & np.isfinite(E.M2_E1)]
    res[w] = {int(q): {"n": int(len(g)), "NONE": round(float((g.status == "NONE").mean()), 3), "FAIL": round(float((g.status == "FAIL").mean()), 3),
                       "E1_raw": round(float(g.R2_E1.mean()), 2), "E1_vs_mkt": round(float(g.M2_E1.mean()), 2)} for q, g in G.groupby("pq")}
OUT["E1_by_predicted_quintile"] = res
json.dump(OUT, open(f"{SD}/preweek_desc.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float))
