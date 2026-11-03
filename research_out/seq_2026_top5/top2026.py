"""SEQ_2026_TOP5 — descriptive (user 2026-11-03): this year's top-5 3-bar sequences (F1 TZ+L, F2 + line5; RARE_SEQ_V1B keys).
2026 events only with a complete 60-bar Book horizon (purged); n >= 30 on >= 15 days; ranked by Book win.
For each: 2004-25 history by year, by index (2021+ universe rows of the 20-y DB), live hits in the last 15 sessions."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21

KD = f"{RO}/rare_seq_v1b/data"
bk = Book21(first="2004-01-02", last="2026-10-28")
el = bk.ok & np.isfinite(bk.A2)
c = duckdb.connect(); c.execute("SET preserve_insertion_order=false")
c.register("bkx", pd.DataFrame({"sym": bk.B["sym"].to_numpy(), "d": bk.D, "row": np.arange(bk.n)}))
K = c.execute(f"SELECT k.ticker, k.date, b.row, k.id1, k.id2, k.keep1, k.keep2 FROM '{KD}/keys.parquet' k LEFT JOIN bkx b ON b.sym = k.ticker AND b.d = k.date").df()
U = c.execute(f"SELECT ticker, CAST(date AS VARCHAR) date, universe FROM '{ROOT}/data/studio_1d_20y.duckdb'.bars WHERE universe IN ('sp500','nasdaq','russell2k')").df() \
    if False else duckdb.connect(f"{ROOT}/data/studio_1d_20y.duckdb", read_only=True).execute(
        "SELECT ticker, CAST(date AS VARCHAR) date, string_agg(DISTINCT universe, ',') u FROM bars WHERE universe IN ('sp500','nasdaq','russell2k') GROUP BY 1,2").df()
uni = U.set_index(["ticker", "date"]).u
last15 = sorted(K.date.unique())[-15:]
out = {}
for fam in ("1", "2"):
    dic = pd.read_parquet(f"{KD}/dict_F{fam}.parquet").set_index("id").key
    k = K[~pd.isna(K[f"id{fam}"]) & K[f"keep{fam}"].fillna(False)].copy(); k["id"] = k[f"id{fam}"].astype(np.int64)
    kb = k[k.row.notna()].copy(); r = kb.row.to_numpy(np.int64)
    kb = kb[el[r]]; r = kb.row.to_numpy(np.int64)
    kb["y"] = kb.date.str[:4]; kb["win"] = (bk.R2[r] > 0).astype(float); kb["A2"] = bk.A2[r]; kb["R2"] = bk.R2[r]
    kb["full"] = bk.in_window(r, "2004-01-02", "2026-10-28")                       # complete 60-bar horizon
    y26 = kb[(kb.y == "2026") & kb.full]
    g = y26.groupby("id").agg(n=("win", "size"), days=("date", "nunique"), win=("win", "mean"), A2=("A2", "mean"), R2med=("R2", "median"))
    top = g[(g.n >= 30) & (g.days >= 15)].sort_values(["win", "n"], ascending=False).head(5)
    base26 = y26.win.mean() * 100
    recs = []
    for i, t in top.iterrows():
        h = kb[(kb.id == i) & (kb.y < "2026")]
        hy = h.groupby("y").agg(n=("win", "size"), win=("win", "mean"), A2=("A2", "mean"))
        e26 = y26[y26.id == i]
        by_uni = {}
        for u_ in ("sp500", "nasdaq", "russell2k"):
            mm = e26.apply(lambda x: u_ in str(uni.get((x.ticker, x.date), "")), axis=1)
            by_uni[u_] = {"n": int(mm.sum()), "win": round(float(e26.win[mm].mean() * 100), 1) if mm.sum() else None}
        live = k[(k.id == i) & k.date.isin(last15)][["ticker", "date"]].values.tolist()
        recs.append({"seq": dic.get(i), "2026": {"n": int(t.n), "days": int(t.days), "win": round(t.win * 100, 1), "A2": round(t.A2, 2), "R2_median": round(t.R2med, 2)},
                     "2026_by_index": by_uni,
                     "history_2004_25": {"n": int(len(h)), "win": round(float(h.win.mean() * 100), 1) if len(h) else None, "A2": round(float(h.A2.mean()), 2) if len(h) else None,
                                         "years_win_gt_base": None},
                     "history_by_year": {y: f"{int(v.n)} · {v.win*100:.0f}% · {v.A2:+.1f}" for y, v in hy.iterrows()},
                     "live_last_15_sessions": live,
                     "events_2026": e26.sort_values("date")[["ticker", "date", "R2"]].round(1).values.tolist()})
    out[f"F{fam}"] = {"base_2026_win": round(base26, 1), "top5": recs}
json.dump(out, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
for f, v in out.items():
    print(f, "2026 base win", v["base_2026_win"])
    for r in v["top5"]:
        print(" ", r["seq"], r["2026"], "| hist", r["history_2004_25"]["n"], r["history_2004_25"]["win"], r["history_2004_25"]["A2"], "| idx", r["2026_by_index"], "| live", r["live_last_15_sessions"][:8])
        print("    by year:", r["history_by_year"])
