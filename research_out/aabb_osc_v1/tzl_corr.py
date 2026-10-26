"""AABB one-bar geometry (user Pine 261026_AABB_1BAR: open/close vs the PREVIOUS bar's body, 9 states) × our TZL codes.
Descriptive (user: "mxolod es da chveni TZL minda corelaciashi ganvixilot"). Part 1 overlap (contingency, Cramér's V,
normalised mutual information); part 2 information on outcome (hbook Book.adj): does the state add to the TZ code and
the TZ code to the state, halves 2004-12 / 2013-21 side by side. No seal, no selection."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd, duckdb
from hbook import HBook
pd.set_option("display.width", 260); pd.set_option("display.max_columns", 40)
ST = ["BA", "IA", "BI", "AA", "II", "BB", "AI", "IB", "AB"]   # script's score order +4 … −4

X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute("""
    SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, close c, coalesce(t_sig,'') t, coalesce(z_sig,'') z, coalesce(l_sig,'') l
    FROM bars WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
tk = X.ticker.to_numpy(); o = X.o.to_numpy(float); c = X.c.to_numpy(float); same = np.r_[False, tk[1:] == tk[:-1]]
top = np.r_[np.nan, np.fmax(o, c)[:-1]]; bot = np.r_[np.nan, np.fmin(o, c)[:-1]]
z = lambda p: np.where(p > top, "A", np.where(p < bot, "B", "I"))
X["st"] = np.where(same & np.isfinite(top), np.char.add(z(o).astype("U1"), z(c).astype("U1")), "")
X["tz"] = np.where(X.t != "", X.t, X.z); X = X[(X.st != "") & (X.tz != "")]
Bk = HBook(seed=20261118, first="2004-01-02", last="2021-09-30"); el = np.flatnonzero(Bk.ok); A = np.full(Bk.n, np.nan); A[el] = Bk.adj(el)
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
hi = pos.reindex(pd.MultiIndex.from_arrays([X.ticker, X.d])).to_numpy(); ok = np.isfinite(hi)
X["adj"] = np.where(ok, A[np.where(ok, hi, 0).astype(np.int64)], np.nan); X = X[np.isfinite(X.adj)].copy()
X["half"] = np.where(X.d <= "2012-12-31", "A", "B"); print("bars", len(X))


def cramer(a, b):
    t = pd.crosstab(a, b).to_numpy(float); n = t.sum(); e = t.sum(1, keepdims=True) * t.sum(0, keepdims=True) / n
    chi = ((t - e) ** 2 / e).sum(); return float(np.sqrt(chi / n / (min(t.shape) - 1)))


def nmi(a, b):     # mutual information / entropy of b  (share of b's uncertainty removed by knowing a)
    t = pd.crosstab(a, b).to_numpy(float); p = t / t.sum(); pa = p.sum(1, keepdims=True); pb = p.sum(0, keepdims=True)
    with np.errstate(divide="ignore", invalid="ignore"):
        mi = np.nansum(p * np.log(p / (pa * pb))); hb = -np.nansum(pb * np.log(pb))
    return float(mi / hb)


OUT = {"overlap": {"cramers_v_state_tz": round(cramer(X.st, X.tz), 3), "cramers_v_state_L": round(cramer(X.st, X.l), 3),
                   "share_of_state_explained_by_tz": round(nmi(X.tz, X.st), 3), "share_of_tz_explained_by_state": round(nmi(X.st, X.tz), 3),
                   "share_of_state_explained_by_L": round(nmi(X.l, X.st), 3)}}
print("\n=== overlap", OUT["overlap"])
ct = (pd.crosstab(X.tz, X.st, normalize="index") * 100).round(0)[ST]; ct["n"] = X.tz.value_counts()
ct = ct.sort_values("n", ascending=False); print("\n=== each TZ code: % of its bars in each geometry state"); print(ct.to_string())
OUT["tz_rows_pct"] = ct.reset_index().to_dict("records")

# part 2 — outcome
g_tz = X.groupby(["tz", "half"]).adj.mean().unstack(); g_st = X.groupby(["st", "half"]).adj.mean().unstack()
cell = X.groupby(["tz", "st", "half"]).adj.agg(["mean", "size"]).unstack("half")
cell = cell[(cell[("size", "A")] >= 300) & (cell[("size", "B")] >= 300)]
L = pd.DataFrame({"n_A": cell[("size", "A")], "n_B": cell[("size", "B")],
                  "lift_A": cell[("mean", "A")] - g_tz.reindex(cell.index.get_level_values(0))["A"].to_numpy(),
                  "lift_B": cell[("mean", "B")] - g_tz.reindex(cell.index.get_level_values(0))["B"].to_numpy()}).round(2)
L["both_same_sign_0.3"] = (np.sign(L.lift_A) == np.sign(L.lift_B)) & (L.lift_A.abs() >= 0.3) & (L.lift_B.abs() >= 0.3)
rep = float(np.corrcoef(L.lift_A, L.lift_B)[0, 1])
print(f"\n=== does the state add to the TZ code? cells (tz × state) with n ≥ 300 in both halves: {len(L)}; "
      f"replication corr of the lift A vs B = {rep:+.2f}; cells |lift| ≥ 0.3 same sign both halves: {int(L['both_same_sign_0.3'].sum())}")
print(L[L["both_same_sign_0.3"]].sort_values("lift_B").to_string())
# reverse: tz within state
cell2 = X.groupby(["st", "tz", "half"]).adj.agg(["mean", "size"]).unstack("half")
cell2 = cell2[(cell2[("size", "A")] >= 300) & (cell2[("size", "B")] >= 300)]
L2 = pd.DataFrame({"lift_A": cell2[("mean", "A")] - g_st.reindex(cell2.index.get_level_values(0))["A"].to_numpy(),
                   "lift_B": cell2[("mean", "B")] - g_st.reindex(cell2.index.get_level_values(0))["B"].to_numpy()})
rep2 = float(np.corrcoef(L2.lift_A, L2.lift_B)[0, 1])
sdA = lambda g: float(np.sqrt(np.average((g["A"] - np.average(g["A"])) ** 2)))
print(f"\n=== does the TZ code add to the state? cells {len(L2)}; replication corr A vs B = {rep2:+.2f}")
print("\nspread of outcome across TZ codes (sd of means):", round(float(g_tz.A.std()), 3), round(float(g_tz.B.std()), 3),
      "| across states:", round(float(g_st.A.std()), 3), round(float(g_st.B.std()), 3))
print("\n=== state means"); print(g_st.reindex(ST).round(2).T.to_string())
OUT.update({"state_adds_to_tz": {"cells": len(L), "replication_corr": round(rep, 3), "stable_cells": L[L["both_same_sign_0.3"]].reset_index().to_dict("records")},
            "tz_adds_to_state": {"cells": len(L2), "replication_corr": round(rep2, 3)},
            "sd_means": {"tz": [round(float(g_tz.A.std()), 3), round(float(g_tz.B.std()), 3)], "state": [round(float(g_st.A.std()), 3), round(float(g_st.B.std()), 3)]}})
json.dump(OUT, open(f"{H}/tzl_corr.json", "w"), indent=1, default=str)
