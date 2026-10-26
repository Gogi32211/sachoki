"""POST-HOC exploration (user, 2026-10-26: "aq meotxe barebic rom davamatot"): T3 > T2 > Z4 > X — which 4th bar is best?
Entry after bar 4 (Book.adj at bar 4). Compared with the same X bar NOT preceded by T3 > T2 > Z4. Descriptive only — no verdict;
anything worth using goes to a forward seal. Uses the SEQ_HIST_V1 frames (hist 2004-21 + production 2021-26)."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1")); sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from hbook import HBook
from common import Book
from studio.db import UNIVERSE_PRIORITY_SQL as U
G = {"T1G": "B_REV", "T1": "B_REV", "T4": "B_REV", "T3": "B_REVw", "T5": "B_REVw", "T9": "B_PAUSE", "T10": "B_PAUSE", "T2G": "B_CONT+", "T6": "B_CONT+",
     "T2": "B_CONT", "T11": "B_FADE", "T12": "B_FADE", "Z1G": "S_REV", "Z1": "S_REV", "Z4": "S_REV", "Z3": "S_REVw", "Z5": "S_REVw", "Z12": "S_REVw",
     "Z9": "S_PAUSE", "Z10": "S_PAUSE", "Z2G": "S_CONT+", "Z6": "S_CONT+", "Z2": "S_CONT", "Z11": "S_ABSORB", "Z7": "S_ABSORB"}


def frame(db, where, order):
    X = duckdb.connect(db, read_only=True).execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, coalesce(t_sig,'') t, coalesce(z_sig,'') z,
        coalesce(l_sig,'') l FROM bars WHERE universe <> 'index' {where}
        QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {order}) = 1 ORDER BY ticker, date""").fetchdf()
    X["tz"] = np.where(X.t != "", X.t, X.z); return X


def tag(X):
    tk = X.ticker.to_numpy(); tz = X.tz.to_numpy(); n = len(X)
    sh = lambda a, k: np.r_[np.full(k, "", dtype=object), a[:-k]]
    same = lambda k: np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
    seq = (sh(tz, 3) == "T3") & (sh(tz, 2) == "T2") & (sh(tz, 1) == "Z4") & same(3)
    seq3 = (sh(tz, 2) == "T3") & (sh(tz, 1) == "T2") & (tz == "Z4") & same(2)
    return seq, seq3


rows = []
# hist
HX = frame("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", "", "ticker")
Bk = HBook(seed=20261117, first="2004-01-02", last="2021-09-30"); el = np.flatnonzero(Bk.ok); A = np.full(Bk.n, np.nan); A[el] = Bk.adj(el)
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
hi = pos.reindex(pd.MultiIndex.from_arrays([HX.ticker, HX.d])).to_numpy(); ok = np.isfinite(hi)
HX["adj"] = np.where(ok, A[np.where(ok, hi, 0).astype(np.int64)], np.nan); HX["seq"], HX["seq3"] = tag(HX)
HX["win"] = np.where(HX.d <= "2012-12-31", "2004-12", "2013-21"); rows.append(HX[HX.adj.notna()][["d", "tz", "l", "adj", "seq", "seq3", "win"]])
del Bk, A
# production holdout
PX = frame("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", "AND date >= DATE '2021-06-01'", U)
BkP = Book(seed=20261117); assert len(PX) == BkP.n; el = np.flatnonzero(BkP.ok); AP = np.full(BkP.n, np.nan); AP[el] = BkP.adj(el)
PX["adj"] = AP; PX["seq"], PX["seq3"] = tag(PX); PX = PX[(PX.d >= "2021-10-04") & (PX.d <= "2026-07-20") & PX.adj.notna()]
PX["win"] = "2021-26"; rows.append(PX[["d", "tz", "l", "adj", "seq", "seq3", "win"]])
F = pd.concat(rows, ignore_index=True); F["grp"] = F.tz.map(G).fillna("?")

base3 = F[F.seq3].groupby("win").adj.agg(["mean", "size"]).round(2)
print("T3>T2>Z4 entered at bar 3 (reference):"); print(base3.to_string())
out = {}
for col in ("tz", "grp"):
    s = F[F.seq].groupby([col, "win"]).adj.agg(["mean", "size"]).unstack("win")
    c = F[~F.seq].groupby([col, "win"]).adj.mean().unstack("win")
    t = pd.DataFrame(index=s.index)
    for w in ("2004-12", "2013-21", "2021-26"):
        t[f"n_{w}"] = s[("size", w)].fillna(0).astype(int); t[f"seq_{w}"] = s[("mean", w)].round(2); t[f"vs_ctrl_{w}"] = (s[("mean", w)] - c[w]).round(2)
    t = t[t["n_2004-12"] + t["n_2013-21"] >= 60].sort_values("vs_ctrl_2013-21", ascending=False)
    print(f"\n=== 4th bar by {col} (Book.adj pp; vs_ctrl = same 4th bar without T3>T2>Z4)"); print(t.to_string())
    out[col] = t.reset_index().to_dict("records")
json.dump({"bar3_reference": base3.reset_index().to_dict("records"), **out}, open(f"{H}/explore_t3t2z4.json", "w"), indent=1, default=str)

# ── per-year view (user follow-up: "modi amisi analizi wlebis mixedvit") ──
F["y"] = F.d.str[:4]; F.to_parquet(f"{H}/explore_t3t2z4_frame.parquet", index=False)
SHOW = ["T1", "T9", "Z2", "T3", "Z2G", "Z10", "T5", "Z7", "Z11"]
ref = F[F.seq3].groupby("y").adj.agg(["mean", "size"])
tab = {"bar3 (T3>T2>Z4)": ref}
for x in SHOW:
    tab[x] = F[F.seq & (F.tz == x)].groupby("y").adj.agg(["mean", "size"])
Y = sorted(F.y.unique())
M = pd.DataFrame({k: [f"{v.loc[y,'mean']:+.1f} ({int(v.loc[y,'size'])})" if y in v.index else "·" for y in Y] for k, v in tab.items()}, index=Y)
pd.set_option("display.width", 250); print("\n=== per year: mean Book.adj pp (n)"); print(M.to_string())
pos = {k: f"{int((v['mean'] > 0).sum())}/{len(v)}" for k, v in tab.items()}
tot = {k: f"{(v['mean'] * v['size']).sum() / v['size'].sum():+.2f}" for k, v in tab.items()}
print("\nyears > 0:", pos); print("all years:", tot)
json.dump({"per_year": M.to_dict(), "years_pos": pos, "all": tot}, open(f"{H}/explore_t3t2z4_years.json", "w"), indent=1)
