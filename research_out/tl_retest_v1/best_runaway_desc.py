"""POST-HOC descriptive (user 2026-12-13: "what characterised the very BEST runaways — in detail").
Events = TL_RETEST_V1 ╲ line up-breaks + BOX_RETEST_PATH_V1 ▭ up-exits (liquid-500 days, Book21 stitched 1D, 2004-26).
BEST = top 10 % of ALL breaks of the same kind by Book exit return vs market (M2 at the break bar = entry next open), among
breaks with a measured outcome. Groups: BEST · OTHER_NONE (ran away, not best) · REST (retest / fail / not best).
Every feature is known at the break close (or, in the 'after' block, on the day it is named). "Beyond volatility" = AUC inside
ATR quintiles (C:atrq), because the best returns are naturally the most volatile names. All windows were seen by the parent
studies → nothing here is a verdict; any rule needs a new sealed / forward test.
usage (repo root): backend/.venv/bin/python research_out/tl_retest_v1/best_runaway_desc.py"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
from sklearn.metrics import roc_auc_score  # noqa: E402

LA = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/atoms"
bk = Book21(first="2004-01-02", last="2026-10-28"); M2 = bk.market_excess(); R2 = bk.R2
o, h, l, c = bk.o, bk.h, bk.l, bk.c
atr = bk.B.atr_14.to_numpy(float); vol = bk.B.volume.to_numpy(float); av20 = bk.B.avg_vol_20d.to_numpy(float); ends = bk.ends_of

parts = []
for kind, sd in (("tl", "tl_retest_v1"), ("box", "box_retest_path_v1")):
    e = pd.read_parquet(f"{RO}/{sd}/data/events.parquet"); e["kind"] = kind
    if kind == "tl":
        e["lvl_v"], e["lvl_s"], e["lvl_p"] = e.line_v, e.line_s, e.piv_row
    else:
        e["lvl_v"], e["lvl_s"], e["lvl_p"] = e.ceil, 0.0, e.row_b
    parts.append(e)
E = pd.concat(parts, ignore_index=True)
b = E.row_b.to_numpy()
start_of = bk.starts[np.searchsorted(bk.starts, b, side="right") - 1]
E = E[b - 6 >= start_of].reset_index(drop=True); b = E.row_b.to_numpy()
okm = bk.ok[b] & np.isfinite(M2[b])
E["M2"] = np.where(okm, M2[b], np.nan); E["R2"] = np.where(okm, R2[b], np.nan)
E["atrp"] = atr[b] / c[b] * 100; E["price"] = c[b]
E["year"] = E.d_b.astype(str).str[:4].astype(int)
E["win"] = np.where(bk.in_window(b, "2004-01-02", "2012-12-31"), "MINE", np.where(bk.in_window(b, "2013-01-02", "2021-12-31"), "VERIFY",
                    np.where(bk.in_window(b, "2022-01-03", "2026-10-28"), "HOLDOUT", "")))
E = E[np.isfinite(E.M2)].reset_index(drop=True); b = E.row_b.to_numpy()

# groups
E["best"] = False
for kind in ("tl", "box"):
    m = E.kind == kind
    E.loc[m, "best"] = E.loc[m, "M2"] >= E.loc[m, "M2"].quantile(0.9)
E["grp"] = np.where(E.best, "BEST", np.where(E.status == "NONE", "OTHER_NONE", "REST"))
E["best_atr"] = False                                     # robustness: top 10 % of return / ATR %
for kind in ("tl", "box"):
    m = E.kind == kind; z = E.M2 / E.atrp
    E.loc[m, "best_atr"] = z[m] >= z[m].quantile(0.9)

# after the break (path) — descriptive
def fwd(k):
    eb = ends[b]; j = np.minimum(b + k, eb - 1)
    return np.where(b + k < eb, (c[j] / c[b] - 1) * 100, np.nan)
for k in (1, 2, 3, 5, 10, 20, 60):
    E[f"r{k}"] = fwd(k)
E["mfe60_%"] = [(h[x + 1:min(x + 61, ends[x])].max() / c[x] - 1) * 100 if x + 1 < ends[x] else np.nan for x in b]
E["peak_day60"] = [int(np.argmax(h[x + 1:min(x + 61, ends[x])])) + 1 if x + 1 < ends[x] else -1 for x in b]
E["mae_before_peak_%"] = [(l[x + 1:x + 1 + pk].min() / c[x] - 1) * 100 if pk > 0 else np.nan for x, pk in zip(b, E.peak_day60)]
E["d1_vol_x"] = np.where(b + 1 < ends[b], vol[np.minimum(b + 1, ends[b] - 1)] / av20[b - 6], np.nan)
E["r3_atr"] = (E.r3 / 100 * c[b]) / atr[b]

# known at the break close: break bar, context, the week before, earnings
dense = ["C:rs", "C:spy", "C:band", "C:atrq", "P:ret5", "P:ret20", "P:ret60", "P:dd60", "P:pos20", "P:volr", "P:atrchg", "P:e20", "P:e50", "P:e200", "P:rsi"]
lb = E.lk_b.to_numpy()
for nm in dense:
    arr = np.load(f"{LA}/dense/{nm}.npy", mmap_mode="r"); E[nm] = np.asarray(arr[lb]).astype(float); E.loc[E[nm] < 0, nm] = np.nan
R = b[:, None] + np.arange(-5, 0)[None, :]
lev = E.lvl_v.to_numpy()[:, None] - E.lvl_s.to_numpy()[:, None] * (R - E.lvl_p.to_numpy()[:, None])
E["w_ret_%"] = (c[b - 1] / c[b - 6] - 1) * 100
E["w_vol_x"] = (vol[R] / av20[b - 6][:, None]).mean(1)
E["w_up_days"] = (c[R] > c[R - 1]).sum(1)
E["w_range_atr"] = ((h[R] - l[R]) / atr[R]).mean(1)
E["w_dist_min"] = ((c[R] - lev) / atr[R]).min(1)
so_ = bk.starts[np.searchsorted(bk.starts, b, side="right") - 1]
E["up_close_from_60d_low_%"] = [(c[x] / l[max(s_, x - 60):x + 1].min() - 1) * 100 for x, s_ in zip(b, so_)]
ET = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet", columns=["ticker_asof_event", "reaction_session", "timing_class"]).dropna(subset=["reaction_session"])
ET = ET[ET.timing_class.isin(["HIGH", "MEDIUM"])]
er = bk.rows_of("sym", ET.ticker_asof_event.to_numpy(), ET.reaction_session.astype(str).str[:10].to_numpy()); er = np.unique(er[er >= 0])
E["earn_day"] = np.isin(b, er)                                  # the break bar IS an earnings reaction session
E["earn_wk"] = np.zeros(len(E), bool)
for off in range(1, 6):
    E["earn_wk"] |= np.isin(b - off, er)                      # an earnings reaction in the 5 bars before
E["earn_cov"] = E.year >= 2004                                  # coverage note only

feats = ["brk_dist", "brk_vol", "brk_clv", "brk_gap", "brk_rsi", "pre_dd", "atrp", "price", "up_close_from_60d_low_%",
         "w_ret_%", "w_vol_x", "w_up_days", "w_range_atr", "w_dist_min"] + dense
G = {g: E.grp == g for g in ("BEST", "OTHER_NONE", "REST")}


def auc(y, v):
    m = np.isfinite(v)
    return float(roc_auc_score(y[m], v[m])) if m.sum() > 200 and 0 < y[m].mean() < 1 else np.nan


def auc_in(y, v, g):
    a, w = [], []
    for q in np.unique(g[np.isfinite(g)]):
        m = g == q; x = auc(y[m], v[m])
        if x == x:
            a.append(x); w.append(m.sum())
    return float(np.average(a, weights=w)) if a else np.nan


OUT = {"n": int(len(E)), "n_by_kind": E.kind.value_counts().to_dict(), "best_cut_M2": {k: round(float(E.M2[(E.kind == k) & E.best].min()), 2) for k in ("tl", "box")},
       "best_status_share": E[E.best].status.value_counts(normalize=True).round(3).to_dict(),
       "note": "POST-HOC descriptive; BEST = top 10 % by Book exit vs market within kind; AUCatr = inside ATR quintiles"}
OUT["outcome_by_group"] = {g: {"n": int(m.sum()), "R2_mean": round(float(E.R2[m].mean()), 2), "R2_median": round(float(E.R2[m].median()), 2),
                               "M2_mean": round(float(E.M2[m].mean()), 2), "r60_median": round(float(E.r60[m].median()), 2),
                               "mfe60_median_%": round(float(E["mfe60_%"][m].median()), 1), "peak_day60_median": int(E.peak_day60[m].median()),
                               "mae_before_peak_median_%": round(float(E["mae_before_peak_%"][m].median()), 1)} for g, m in G.items()}
yb = E.best.to_numpy(); ya = E.best_atr.to_numpy(); aq = E["C:atrq"].to_numpy(float)
prof = {}
for f in feats:
    v = E[f].to_numpy(float)
    r = {g: round(float(np.nanmedian(v[m.to_numpy()])), 3) for g, m in G.items()}
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        mw = (E.win == w).to_numpy()
        r[f"AUC_{w}"] = round(auc(yb[mw], v[mw]), 3)
        r[f"AUCatr_{w}"] = round(auc_in(yb[mw], v[mw], aq[mw]), 3)
    r["AUC_bestATR_all"] = round(auc(ya, v), 3)
    nm = (E.status == "NONE").to_numpy()
    r["AUC_best_vs_otherNONE"] = round(auc(yb[nm], v[nm]), 3)
    prof[f] = r
OUT["features"] = dict(sorted(prof.items(), key=lambda kv: -abs(np.nan_to_num(kv[1]["AUCatr_VERIFY"], nan=0.5) - 0.5)))
cat = {}
for f, lab in (("C:rs", {0: "RS broken", 1: "RS intact"}), ("C:spy", {0: "SPY↑ quiet", 1: "SPY↑ volatile", 2: "SPY↓ quiet", 3: "SPY↓ volatile"}),
               ("C:band", {0: "<$21", 1: "$21-89", 2: "≥$89"}), ("C:atrq", {i: f"ATR q{i}" for i in range(5)})):
    for k, nm in lab.items():
        m = E[f] == k
        cat[nm] = {"share_all": round(float(m.mean()), 3), "best_rate": round(float(E.best[m].mean()), 3), "n": int(m.sum())}
for f in ("earn_day", "earn_wk"):
    for k in (True, False):
        m = E[f] == k
        cat[f"{f}={k}"] = {"share_all": round(float(m.mean()), 3), "best_rate": round(float(E.best[m].mean()), 3), "n": int(m.sum()),
                           "best_rate_by_win": {w: round(float(E.best[m & (E.win == w)].mean()), 3) for w in ("MINE", "VERIFY", "HOLDOUT")}}
OUT["categories_best_rate"] = cat
OUT["by_year"] = {int(y): {"n": int(len(g)), "best_rate": round(float(g.best.mean()), 3)} for y, g in E.groupby("year")}
# path after the break: what the best did day by day (descriptive) and how early it shows
OUT["after_median"] = {g: {k: round(float(E[k][m].median()), 2) for k in ("r1", "r2", "r3", "r5", "r10", "r20", "d1_vol_x", "r3_atr")} for g, m in G.items()}
dq = pd.cut(E.r3_atr, [-np.inf, -1, 0, 1, 2, 3, np.inf])
j3 = b + 3; ok3 = (j3 < ends[b]) & bk.ok[np.minimum(j3, len(c) - 1)]
E["M2_day3"] = np.where(ok3, M2[np.minimum(j3, len(c) - 1)], np.nan)          # entry decided at the day-3 close (next open)
OUT["best_rate_by_day3_move_ATR"] = {str(k): {"n": int(len(g)), "best_rate": round(float(g.best.mean()), 3),
                                              "M2_entry_day3": {w: round(float(g.M2_day3[g.win == w].mean()), 2) for w in ("MINE", "VERIFY", "HOLDOUT")}}
                                     for k, g in E.groupby(dq, observed=True)}
# marks at the break bar or in the week before: observed / expected BEST inside ATR quintiles, MINE and VERIFY
meta = json.load(open(f"{LA}/atoms.json")); names = meta["names"]; fam = meta["family"]; cov = meta["coverage"]
keep = [i for i, nm in enumerate(names) if nm not in meta["dense"] and cov.get(nm, {}).get("hist") and not str(fam[i]).startswith("〰 FURIE")]
indptr = np.load(f"{LA}/indptr.npy"); nrows = np.array(meta["nrows"], np.int64); rows_all = np.load(f"{LA}/rows.npy", mmap_mode="r")
base = pd.Series(yb.astype(float)).groupby([E.win.to_numpy(), np.nan_to_num(aq, nan=-1)]).mean()
res = {"break_bar": [], "week_before": []}
m21 = E.win.isin(["MINE", "VERIFY"]).to_numpy()
for j in keep:
    a0 = indptr[j]; ar = np.sort(np.asarray(rows_all[a0:a0 + nrows[j]]))
    if not len(ar):
        continue
    def has(off):
        q = lb - off; ix = np.minimum(np.searchsorted(ar, q), len(ar) - 1); return ar[ix] == q
    hb = has(0); hw = np.zeros(len(lb), bool)
    for off in range(1, 6):
        hw |= has(off)
    for key, hit in (("break_bar", hb), ("week_before", hw)):
        if not (0.02 <= hit[m21].mean() <= 0.6):
            continue
        row = {"mark": names[j], "share_BEST": round(float(hit[m21 & yb].mean()), 3), "share_rest": round(float(hit[m21 & ~yb].mean()), 3)}
        okk = True
        for w in ("MINE", "VERIFY", "HOLDOUT"):
            m = (E.win == w).to_numpy() & hit
            if m.sum() < 150:
                row[f"oe_{w}"] = None; okk = okk and w == "HOLDOUT"; continue
            ex = base.reindex(pd.MultiIndex.from_arrays([E.win.to_numpy()[m], np.nan_to_num(aq[m], nan=-1)])).to_numpy()
            row[f"oe_{w}"] = round(float(yb[m].mean() / np.nanmean(ex)), 3)
        if okk:
            res[key].append(row)
for key in res:
    L = [r for r in res[key] if (r["oe_MINE"] - 1) * (r["oe_VERIFY"] - 1) > 0]
    L.sort(key=lambda r: -min(abs(r["oe_MINE"] - 1), abs(r["oe_VERIFY"] - 1)))
    OUT[f"marks_{key}_tested"] = len(res[key]); OUT[f"marks_{key}_same_side_top"] = L[:25]
# examples
top = E[E.best].sort_values("M2", ascending=False)
OUT["examples_top"] = top.head(25)[["sym", "d_b", "kind", "R2", "M2", "r20", "r60", "brk_dist", "brk_vol", "earn_day", "atrp", "price"]].round(2).astype(str).to_dict("records")
OUT["examples_median_best"] = top.iloc[len(top) // 2 - 6:len(top) // 2 + 6][["sym", "d_b", "kind", "R2", "M2", "r60", "brk_dist", "brk_vol", "earn_day"]].round(2).astype(str).to_dict("records")
E.to_parquet(f"{H}/data/best_runaway_frame.parquet")
json.dump(OUT, open(f"{H}/best_runaway_desc.json", "w"), indent=1, ensure_ascii=False, default=float)
print(json.dumps(OUT, indent=1, ensure_ascii=False, default=float)[:3000])
