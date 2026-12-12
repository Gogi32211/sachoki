"""POST-HOC descriptive (after TL_RETEST_V1 0/2; same as box_retest_path_v1/runaway_desc.py): what characterises the exits that RUN AWAY (status NONE: no retest, no fail in
20 bars) — only what is known at the exit bar's close. Nothing here is a verdict; any rule found needs its own sealed test.
usage (repo root): backend/.venv/bin/python research_out/tl_retest_v1/runaway_desc.py"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from sklearn.metrics import roc_auc_score  # noqa: E402
import lightgbm as lgb  # noqa: E402
LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
bk = Book21(first="2004-01-02", last="2026-10-28"); M2 = bk.market_excess(); R2 = bk.R2
E = pd.read_parquet(f"{H}/data/events.parquet")
b = E.row_b.to_numpy(); ok = bk.ok[b] & np.isfinite(M2[b])
E["M2_E1"] = np.where(ok, M2[b], np.nan); E["R2_E1"] = np.where(ok, R2[b], np.nan)
E["win"] = np.where(bk.in_window(b, "2004-01-02", "2012-12-31"), "MINE", np.where(bk.in_window(b, "2013-01-02", "2021-12-31"), "VERIFY",
                    np.where(bk.in_window(b, "2022-01-03", "2026-10-28"), "HOLDOUT", "")))
# path after the exit (descriptive): best high within 20 bars, % and ATR
c, h, l = bk.c, bk.h, bk.l; atr = bk.B.atr_14.to_numpy(float); ends = bk.ends_of
E["mfe20"] = [(h[x + 1:min(x + 21, ends[x])].max() / c[x] - 1) * 100 if x + 1 < ends[x] else np.nan for x in b]
E["day_best"] = [int(np.argmax(h[x + 1:min(x + 21, ends[x])])) + 1 if x + 1 < ends[x] else -1 for x in b]
E["hold_low"] = [(l[x + 1:min(x + 21, ends[x])].min() - (v - sl * (x + 1 - p))) / atr[x] if x + 1 < ends[x] else np.nan for x, v, sl, p in zip(b, E.line_v, E.line_s, E.piv_row)]
# dense context at the exit bar
dense = ["C:rs", "C:spy", "C:band", "C:atrq", "P:ret5", "P:ret20", "P:ret60", "P:dd60", "P:pos20", "P:volr", "P:atrchg", "P:e20", "P:e50", "P:e200", "P:rsi"]
lb = E.lk_b.to_numpy()
for nm in dense:
    arr = np.load(f"{LA}/dense/{nm}.npy", mmap_mode="r"); E[nm] = np.asarray(arr[lb]).astype(float); E.loc[E[nm] < 0, nm] = np.nan
# sparse marks at the exit bar
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; fam = meta["family"]; cov = meta["coverage"]
keep = [i for i, nm in enumerate(names) if nm not in meta["dense"] and cov.get(nm, {}).get("hist") and not str(fam[i]).startswith("〰 FURIE")]
indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64); rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")
order = np.argsort(lb); slb = lb[order]; MK = {}
for j in keep:
    a = indptr[j]; ar = np.asarray(rows_all[a:a + nrows[j]]); m = np.zeros(len(lb), bool); m[order] = np.isin(slb, ar)
    if 0.03 <= m.mean() <= 0.6: MK[names[j]] = m
print("marks at exit bar kept", len(MK), flush=True)
A = E[E.win.isin(["MINE", "VERIFY"])].copy(); y = (A.status == "NONE").to_numpy()
OUT = {"n_2004_21": int(len(A)), "status": A.status.value_counts(normalize=True).round(3).to_dict()}
# 1) what happens after (path) and what it earns
OUT["after"] = {s: {"n": int((A.status == s).sum()), "E1_raw": round(A.R2_E1[A.status == s].mean(), 2), "E1_vs_mkt": round(A.M2_E1[A.status == s].mean(), 2),
                    "E1_raw_median": round(A.R2_E1[A.status == s].median(), 2), "mfe20_median_%": round(A.mfe20[A.status == s].median(), 2),
                    "best_day_median": int(A.day_best[A.status == s].median()), "lowest_low_vs_ceil_ATR_median": round(A.hold_low[A.status == s].median(), 2)}
                for s in ("NONE", "RETEST", "FAIL")}
# 2) exit-bar features: medians by status + AUC for NONE
feats = ["line_len", "brk_vol", "brk_clv", "brk_dist", "brk_gap", "brk_rsi", "pre_dd"] + dense
prof = {}
for f in feats:
    v = A[f].to_numpy(float); m = np.isfinite(v)
    auc = roc_auc_score(y[m], v[m]) if m.sum() > 100 else np.nan
    prof[f] = {"NONE": round(float(np.nanmedian(v[y])), 3), "RETEST": round(float(np.nanmedian(v[(A.status == "RETEST").to_numpy()])), 3),
               "FAIL": round(float(np.nanmedian(v[(A.status == "FAIL").to_numpy()])), 3), "AUC_none": round(float(auc), 3)}
OUT["exit_bar_features"] = dict(sorted(prof.items(), key=lambda kv: -abs(kv[1]["AUC_none"] - 0.5)))
# 3) marks at the exit bar: frequency in NONE vs the rest
mk = []
iA = A.index.to_numpy()
for nm, m in MK.items():
    mm = m[iA]; fn, fo = mm[y].mean(), mm[~y].mean()
    if max(fn, fo) >= 0.05: mk.append((nm, round(float(fn), 3), round(float(fo), 3), round(float((fn + 1e-3) / (fo + 1e-3)), 2)))
mk.sort(key=lambda t: -abs(np.log(t[3]))); OUT["marks_none_vs_rest"] = mk[:20]
# 4) how predictable is NONE from the exit bar alone? LightGBM fit on MINE, scored on VERIFY / HOLDOUT
X = pd.DataFrame({f: E[f] for f in feats})
top_marks = [t[0] for t in mk[:40]]
for nm in top_marks: X["mk:" + nm] = MK[nm].astype(float)
yy = (E.status == "NONE").astype(int).to_numpy()
COLS = list(X.columns); X.columns = [f"f{i}" for i in range(len(COLS))]
mM, mV, mH = (E.win == "MINE").to_numpy(), (E.win == "VERIFY").to_numpy(), (E.win == "HOLDOUT").to_numpy()
clf = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.03, num_leaves=15, min_child_samples=80, subsample=0.8, subsample_freq=1,
                         colsample_bytree=0.8, random_state=20261124, verbose=-1)
clf.fit(X[mM], yy[mM]); p = clf.predict_proba(X)[:, 1]
OUT["model"] = {"AUC_MINE_in_sample": round(roc_auc_score(yy[mM], p[mM]), 3), "AUC_VERIFY": round(roc_auc_score(yy[mV], p[mV]), 3),
                "AUC_HOLDOUT": round(roc_auc_score(yy[mH], p[mH]), 3), "base_rate_VERIFY": round(yy[mV].mean(), 3)}
imp = pd.Series(clf.booster_.feature_importance("gain"), index=COLS).sort_values(ascending=False)
OUT["model"]["top_features_gain_share"] = (imp / imp.sum()).head(10).round(3).to_dict()
# brk_dist alone (mechanical check)
for w, m in (("VERIFY", mV), ("HOLDOUT", mH)):
    v = E.brk_dist.to_numpy(float); k = m & np.isfinite(v)
    OUT["model"][f"AUC_brk_dist_only_{w}"] = round(roc_auc_score(yy[k], v[k]), 3)
# 5) does a high predicted NONE probability pay at the break? (E1, quintiles cut on MINE predictions)
qs = np.quantile(p[mM], [0.2, 0.4, 0.6, 0.8])
E["pq"] = np.searchsorted(qs, p)
res = {}
for w, m in (("MINE(in-sample)", mM), ("VERIFY", mV), ("HOLDOUT", mH)):
    G = E[m & np.isfinite(E.M2_E1)]
    res[w] = {int(q): {"n": int(len(g)), "NONE_share": round(float((g.status == "NONE").mean()), 3), "FAIL_share": round(float((g.status == "FAIL").mean()), 3),
                       "E1_raw": round(float(g.R2_E1.mean()), 2), "E1_raw_med": round(float(g.R2_E1.median()), 2), "E1_vs_mkt": round(float(g.M2_E1.mean()), 2)}
              for q, g in G.groupby("pq")}
OUT["E1_by_predicted_runaway_quintile"] = res
json.dump(OUT, open(f"{H}/runaway_desc.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)[:9000])
