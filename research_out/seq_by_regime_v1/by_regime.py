"""SEQ_BY_REGIME_V1 — descriptive (user 2026-11-03): do 3-bar sequences work within a MARKET REGIME?
Regime on day t (causal, SPY closes ≤ t from Massive grouped-daily): TREND = SPY > EMA200 (Bull) else Bear;
VOL = SPY 20-day realised vol > its trailing 252-day median (volatile) else calm → 4 regimes.
Per regime: cells (RARE_SEQ_V1B keys F1 TZ+L ×3, F2 + line5 ×3) with n >= 30 on >= 15 days in 2004-12 → top 5 and top 1 % by
Book win → the same regime in 2013-21 and 2022-26 vs the regime base and 2,000 random same-size picks from the pool."""
import os, sys, json, glob, gzip
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd, duckdb
from scipy.stats import spearmanr
import logging; logging.disable(logging.WARNING)
from book2 import Book21

SRC = "/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d"
spy = {}
for p in sorted(glob.glob(f"{SRC}/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            spy[os.path.basename(p)[:10]] = r["c"]; break
spy = pd.Series(spy).sort_index()
ema = spy.ewm(span=200, adjust=False, min_periods=120).mean()
rv = np.log(spy).diff().rolling(20).std() * np.sqrt(252)
med = rv.rolling(252, min_periods=120).median()
REG = pd.Series(np.where(spy > ema, "Bull", "Bear"), index=spy.index) + "-" + pd.Series(np.where(rv > med, "volatile", "calm"), index=spy.index)
REG[ema.isna() | med.isna()] = None
print("SPY days", len(spy), spy.index[0], spy.index[-1], "| regime share", REG.value_counts(normalize=True).round(3).to_dict())

KD = f"{RO}/rare_seq_v1b/data"
bk = Book21(first="2004-01-02", last="2026-10-28")
el = bk.ok & np.isfinite(bk.A2)
c = duckdb.connect(); c.execute("SET preserve_insertion_order=false")
c.register("bkx", pd.DataFrame({"sym": bk.B["sym"].to_numpy(), "d": bk.D, "row": np.arange(bk.n)}))
K = c.execute(f"SELECT b.row, k.id1, k.id2, k.keep1, k.keep2 FROM '{KD}/keys.parquet' k JOIN bkx b ON b.sym = k.ticker AND b.d = k.date").df()
row = K.row.to_numpy(np.int64); ok = el[row]
D = bk.D[row]; R = REG.reindex(D).to_numpy(); WIN = (bk.R2[row] > 0).astype(float); A2 = bk.A2[row]
ERA = np.select([bk.in_window(row, "2004-01-02", "2012-12-31"), bk.in_window(row, "2013-01-02", "2021-12-31"),
                 bk.in_window(row, "2022-01-03", "2026-10-28")], ["A_2004-12", "B_2013-21", "C_2022-26"], None)
ok &= pd.notna(R) & pd.notna(ERA)
REGS = ["Bull-calm", "Bull-volatile", "Bear-calm", "Bear-volatile"]
base = pd.DataFrame({"r": R[ok], "e": ERA[ok], "w": WIN[ok], "a": A2[ok]}).groupby(["r", "e"]).agg(n=("w", "size"), win=("w", "mean"), A2=("a", "mean"))
base["win"] = (base.win * 100).round(1); base["A2"] = base.A2.round(2)
print("\nBASE by regime × era\n", base.unstack("e").to_string())
rng = np.random.default_rng(20261124); res = {"base": base.reset_index().to_dict("records"), "fam": {}}
lines = []
for fam in ("1", "2"):
    m = ok & K[f"keep{fam}"].fillna(False).to_numpy(bool) & ~pd.isna(K[f"id{fam}"]).to_numpy()
    df = pd.DataFrame({"id": K[f"id{fam}"].to_numpy()[m].astype(np.int64), "r": R[m], "e": ERA[m], "d": D[m], "w": WIN[m], "a": A2[m]})
    g = df.groupby(["r", "e", "id"]).agg(n=("w", "size"), days=("d", "nunique"), wins=("w", "sum"), a=("a", "sum")).reset_index()
    dic = pd.read_parquet(f"{KD}/dict_F{fam}.parquet").set_index("id").key
    for reg in REGS:
        A = g[(g.r == reg) & (g.e == "A_2004-12") & (g.n >= 30) & (g.days >= 15)].set_index("id")
        Bx = g[(g.r == reg) & (g.e == "B_2013-21")].set_index("id"); Cx = g[(g.r == reg) & (g.e == "C_2022-26")].set_index("id")
        A["win"] = A.wins / A.n
        bw = base.loc[(reg, "B_2013-21"), "win"]; cw = base.loc[(reg, "C_2022-26"), "win"]
        def pooled(ids, X):
            x = X.reindex(ids).dropna(subset=["n"])
            return (round(float(x.wins.sum() / x.n.sum() * 100), 1) if x.n.sum() else None, int(x.n.sum()), round(float(x.a.sum() / x.n.sum()), 2) if x.n.sum() else None)
        rec = {"pool_cells": len(A)}
        for lab, k in (("top5", 5), ("top1pct", max(5, int(round(len(A) * 0.01))))):
            ids = A.sort_values(["win", "n"], ascending=False).index[:k]
            pB = pooled(ids, Bx); pC = pooled(ids, Cx)
            pl = [pooled(rng.choice(A.index, len(ids), replace=False), Bx)[0] for _ in range(2000)]
            pl = np.array([x for x in pl if x is not None])
            rec[lab] = {"k": len(ids), "A_win": round(float(A.loc[ids].wins.sum() / A.loc[ids].n.sum() * 100), 1), "B_win_n_A2": pB, "B_base": bw,
                        "B_placebo_p95": round(float(np.quantile(pl, .95)), 1), "C_win_n_A2": pC, "C_base": cw}
        # rank IC of cell win between eras (cells with n >= 30 in both A and B, same regime)
        j = A[["win"]].join((Bx.wins / Bx.n).rename("bw").to_frame().assign(bn=Bx.n), how="inner"); j = j[j.bn >= 30]
        rec["rank_ic_A_vs_B"] = round(float(spearmanr(j.win, j.bw).correlation), 3) if len(j) > 20 else None
        rec["rank_ic_cells"] = int(len(j))
        top = A.sort_values(["win", "n"], ascending=False).head(5)
        rec["top5_list"] = [{"seq": dic.get(i), "A_n": int(top.loc[i, "n"]), "A_win": round(float(top.loc[i, "win"] * 100), 1),
                             "B_n": int(Bx.n.get(i, 0)), "B_win": round(float(Bx.wins.get(i, np.nan) / Bx.n.get(i, np.nan) * 100), 1) if Bx.n.get(i, 0) else None,
                             "C_n": int(Cx.n.get(i, 0)), "C_win": round(float(Cx.wins.get(i, np.nan) / Cx.n.get(i, np.nan) * 100), 1) if Cx.n.get(i, 0) else None}
                            for i in top.index]
        res["fam"].setdefault(f"F{fam}", {})[reg] = rec
        t1 = rec["top1pct"]
        lines.append(f"F{fam} {reg:14s} pool {len(A):5d} | top1% k {t1['k']:3d}: A {t1['A_win']}% → B {t1['B_win_n_A2']} (base {bw}, p95 {t1['B_placebo_p95']}) → C {t1['C_win_n_A2']} (base {cw}) | "
                     f"top5 A {rec['top5']['A_win']}% → B {rec['top5']['B_win_n_A2']} | IC {rec['rank_ic_A_vs_B']} ({rec['rank_ic_cells']})")
print("\n" + "\n".join(lines))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
