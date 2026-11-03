"""SEQ_BY_YEAR_V1 — descriptive (user 2026-11-03): which 3-bar sequences were best in each year, and what the same
sequence did the NEXT year. Keys = RARE_SEQ_V1B corrected tokens (F1 TZ+L ×3, F2 + line5 ×3). Outcome = Book21 trade
(win = R2 > 0, A2 = vs date × band × ATR control). Per year: cells with n >= 30 events on >= 15 days, top 5 by win %."""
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
K = c.execute(f"SELECT b.row, k.id1, k.id2, k.keep1, k.keep2 FROM '{KD}/keys.parquet' k JOIN bkx b ON b.sym = k.ticker AND b.d = k.date").df()
row = K.row.to_numpy(np.int64); ok = el[row]
Y = pd.Series(bk.D[row]).str[:4].astype(int).to_numpy(); D = bk.D[row]
WIN = (bk.R2[row] > 0).astype(float); A2 = bk.A2[row]
base = pd.DataFrame({"y": Y[ok], "w": WIN[ok], "a": A2[ok]}).groupby("y").agg(base_win=("w", "mean"), base_A2=("a", "mean"))
out = {}
for fam in ("1", "2"):
    m = ok & K[f"keep{fam}"].fillna(False).to_numpy(bool) & ~pd.isna(K[f"id{fam}"]).to_numpy()
    df = pd.DataFrame({"id": K[f"id{fam}"].to_numpy()[m].astype(np.int64), "y": Y[m], "d": D[m], "w": WIN[m], "a": A2[m]})
    g = df.groupby(["id", "y"]).agg(n=("w", "size"), days=("d", "nunique"), win=("w", "mean"), A2=("a", "mean")).reset_index()
    nxt = g[["id", "y", "n", "win", "A2"]].assign(y=lambda x: x.y - 1).rename(columns={"n": "next_n", "win": "next_win", "A2": "next_A2"})
    g = g.merge(nxt, on=["id", "y"], how="left")
    q = g[(g.n >= 30) & (g.days >= 15)]
    top = q.sort_values(["y", "win", "n"], ascending=[True, False, False]).groupby("y").head(5)
    dic = pd.read_parquet(f"{KD}/dict_F{fam}.parquet").set_index("id").key
    top = top.assign(sequence=top.id.map(dic)).merge(base, left_on="y", right_index=True)
    top["next_base_win"] = top.y.map(lambda y: base.base_win.get(y + 1, np.nan))
    for col in ("win", "next_win", "base_win", "next_base_win"):
        top[col] = (top[col] * 100).round(1)
    top = top[["y", "sequence", "n", "win", "A2", "base_win", "next_n", "next_win", "next_A2", "next_base_win"]].round(2)
    out[f"F{fam}"] = top
    # persistence summary: every year's top 5 (and top 1 %) → next year
    p = top.dropna(subset=["next_n"])
    print(f"F{fam}: cells/yr eligible ~{int(q.groupby('y').size().median())}, top-5 win {top.win.mean():.1f} % → next year {np.average(p.next_win, weights=p.next_n):.1f} % "
          f"(next base {p.next_base_win.mean():.1f}), next A2 {np.average(p.next_A2, weights=p.next_n):+.2f}, next_n median {int(p.next_n.median())}, "
          f"rows with a next year {len(p)}/{len(top)}")
for k, v in out.items():
    v.to_csv(f"{H}/top5_{k}.csv", index=False)
base.assign(base_win=lambda b: (b.base_win * 100).round(1), base_A2=lambda b: b.base_A2.round(2)).to_csv(f"{H}/base_by_year.csv")
json.dump({k: v.to_dict("records") for k, v in out.items()}, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
print(out["F1"].to_string(index=False, max_colwidth=40))
