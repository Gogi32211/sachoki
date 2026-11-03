"""SEQ_REGIME_REVERSE_V1 — descriptive robustness of SEQ_BY_REGIME_V1's one survivor (F1 Bear-volatile): pick the top 1 % of 3-bar
sequences on Bear-volatile days of 2013-21 (n >= 30, >= 15 days, by Book win) and read them in Bear-volatile 2004-12 and 2022-26,
vs the era's Bear-volatile base and 2,000 random same-size picks from the 2013-21 pool. Also the overlap with the forward basket
(picked on 2004-12). Same regime definition, keys (RARE_SEQ_V1B) and Book21 outcome."""
import os, sys, json, glob, gzip
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21

SRC = "/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d"
spy = {}
for p in sorted(glob.glob(f"{SRC}/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            spy[os.path.basename(p)[:10]] = r["c"]; break
spy = pd.Series(spy).sort_index(); ema = spy.ewm(span=200, adjust=False, min_periods=120).mean()
rv = np.log(spy).diff().rolling(20).std() * np.sqrt(252); med = rv.rolling(252, min_periods=120).median()
BV = ((spy < ema) & (rv > med) & ema.notna() & med.notna())
KD = f"{RO}/rare_seq_v1b/data"
bk = Book21(first="2004-01-02", last="2026-10-28")
el = bk.ok & np.isfinite(bk.A2); bv = BV.reindex(bk.D).fillna(False).to_numpy()
c = duckdb.connect(); c.execute("SET preserve_insertion_order=false")
c.register("bkx", pd.DataFrame({"sym": bk.B["sym"].to_numpy(), "d": bk.D, "row": np.arange(bk.n)}))
K = c.execute(f"SELECT b.row, k.id1, k.id2, k.keep1, k.keep2 FROM '{KD}/keys.parquet' k JOIN bkx b ON b.sym = k.ticker AND b.d = k.date").df()
ERAS = {"A_2004-12": ("2004-01-02", "2012-12-31"), "B_2013-21": ("2013-01-02", "2021-09-30"), "C_2022-26": ("2022-01-03", "2026-10-28")}
rng = np.random.default_rng(20261124); res = {}
for fam in ("1", "2"):
    row = K.row.to_numpy(np.int64)
    m = el[row] & bv[row] & K[f"keep{fam}"].fillna(False).to_numpy(bool) & ~pd.isna(K[f"id{fam}"]).to_numpy()
    row = row[m]; ids = K[f"id{fam}"].to_numpy()[m].astype(np.int64)
    era = np.full(len(row), None, object)
    for e, (lo, hi) in ERAS.items():
        era[bk.in_window(row, lo, hi)] = e
    df = pd.DataFrame({"id": ids, "e": era, "d": bk.D[row], "w": (bk.R2[row] > 0).astype(float), "a": bk.A2[row], "r": bk.R2[row]}).dropna(subset=["e"])
    g = df.groupby(["e", "id"]).agg(n=("w", "size"), days=("d", "nunique"), wins=("w", "sum"), a=("a", "sum")).reset_index()
    base = df.groupby("e").agg(win=("w", "mean"), A2=("a", "mean"))
    def pick(sel_era):
        P = g[(g.e == sel_era) & (g.n >= 30) & (g.days >= 15)].set_index("id"); P = P.assign(win=P.wins / P.n)
        k = max(5, int(round(len(P) * 0.01)))
        return P, list(P.sort_values(["win", "n"], ascending=False).index[:k])
    def read(idl, e):
        x = g[(g.e == e) & g.id.isin(idl)]
        n = int(x.n.sum())
        return {"n": n, "win": round(float(x.wins.sum() / n * 100), 1) if n else None, "A2": round(float(x.a.sum() / n), 2) if n else None,
                "base_win": round(float(base.loc[e, "win"] * 100), 1), "base_A2": round(float(base.loc[e, "A2"]), 2)}
    out = {}
    for sel in ("A_2004-12", "B_2013-21"):
        P, ids_sel = pick(sel)
        r = {"pool": len(P), "k": len(ids_sel), "in_sample_win": round(float(P.loc[ids_sel].wins.sum() / P.loc[ids_sel].n.sum() * 100), 1)}
        for e in ERAS:
            if e == sel:
                continue
            rd = read(ids_sel, e)
            pl = []
            for _ in range(2000):
                q = read(list(rng.choice(P.index, len(ids_sel), replace=False)), e)["win"]
                if q is not None:
                    pl.append(q)
            rd["placebo_p95"] = round(float(np.quantile(pl, .95)), 1); rd["placebo_p50"] = round(float(np.median(pl)), 1)
            r[e] = rd
        out[f"select_{sel}"] = r; out[f"_ids_{sel}"] = ids_sel
    a, b = set(out.pop("_ids_A_2004-12")), set(out.pop("_ids_B_2013-21"))
    out["basket_overlap"] = {"forward_basket": len(a), "reverse_basket": len(b), "common": len(a & b)}
    # per-row share of each (F1) reverse-basket member in the forward pool's win ranking
    res[f"F{fam}"] = out
    print(f"F{fam}", json.dumps(out, ensure_ascii=False))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
