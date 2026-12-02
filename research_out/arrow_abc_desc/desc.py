"""ARROW × ABC — descriptive (user 2026-12-02 'es iqneb aRweriti iyos, me mgoni sainteresoa'). NOT a sealed test.
2021-26, bars scored by data/row_score.parquet (liquid mask), 1D arrows from data/tz_arrows.parquet (live rules), r20 = close[t+20]/open[t+1]−1,
excess vs the same-day mean of scored bars. Cells: arrow state (↑ / ↓ / coded no arrow / uncoded) × A decile (1-7 / 8-9 / 10).
Contrasts with a day-clustered bootstrap 95 % interval: ↑A10 − ↑A1-7 (A adds to the arrow) and ↑A10 − noarrowA10 (arrow adds to A10), by year.
usage: backend/.venv/bin/python research_out/arrow_abc_desc/desc.py → RESULT.json"""
import os, sys, json, numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
R = pd.read_parquet(f"{ROOT}/data/row_score.parquet", columns=["sym", "d", "A_dec"]); R["d"] = R.d.astype(str).str[:10]; R["t"] = R.sym.astype(str).str.split("~").str[0]
T = pd.read_parquet(f"{ROOT}/data/tz_arrows.parquet", columns=["ticker", "date", "code", "arrow"]); T["d"] = T.date.astype(str).str[:10]
B = duckdb.connect().execute(f"SELECT split_part(sym,'~',1) AS t, sym, d, open, close FROM '{paths.BARS}' WHERE d >= '2021-01-01' ORDER BY sym, d").fetchdf(); B["d"] = B.d.astype(str).str[:10]
g = B.groupby("sym", sort=False); B["r20"] = (g.close.shift(-20) / g.open.shift(-1) - 1) * 100
B = B.merge(R[["t", "d", "A_dec"]], on=["t", "d"]).merge(T[["ticker", "d", "code", "arrow"]].rename(columns={"ticker": "t"}), on=["t", "d"], how="left")
B = B[np.isfinite(B.r20)].copy(); B["r20"] = B.r20.clip(-95, 300); B["ex"] = B.r20 - B.groupby("d").r20.transform("mean")
B["arr"] = np.where(B.arrow == "up", "up", np.where(B.arrow == "dn", "dn", np.where(B.code.notna(), "coded_noarrow", "uncoded")))
B["Ab"] = np.where(B.A_dec == 10, "A10", np.where(B.A_dec >= 8, "A8-9", "A1-7")); B["y"] = B.d.str[:4]
cells = B.groupby(["arr", "Ab"]).agg(n=("ex", "size"), ex=("ex", "mean"), ex_med=("ex", "median"), win=("r20", lambda x: (x > 0).mean() * 100)).round(3)
rng = np.random.default_rng(20261124)
def contrast(df, a, b):
    m = df[(df.arr == a[0]) & (df.Ab == a[1])]; c = df[(df.arr == b[0]) & (df.Ab == b[1])].groupby("d").ex.mean()
    x = m.ex.to_numpy() - c.reindex(m.d).to_numpy(); k = np.isfinite(x); x = x[k]; dd = m.d.to_numpy()[k]
    days, inv = np.unique(dd, return_inverse=True); s = np.bincount(inv, x); w = np.bincount(inv).astype(float)
    I = rng.integers(0, len(days), (2000, len(days))); bs = s[I].sum(1) / w[I].sum(1)
    return {"delta": round(float(x.mean()), 3), "ci95": [round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)], "n": int(len(x)), "days": int(len(days))}
OUT = {"cells": {f"{a}|{b}": v for (a, b), v in cells.to_dict("index").items()},
       "contrast_A10_adds_to_up": contrast(B, ("up", "A10"), ("up", "A1-7")), "contrast_up_adds_to_A10": contrast(B, ("up", "A10"), ("coded_noarrow", "A10")),
       "by_year": {y: {"A10_adds_to_up": contrast(df, ("up", "A10"), ("up", "A1-7"))["delta"], "up_adds_to_A10": contrast(df, ("up", "A10"), ("coded_noarrow", "A10"))["delta"],
                       "upA10": round(float(df[(df.arr == "up") & (df.Ab == "A10")].ex.mean()), 3)} for y, df in B.groupby("y")}}
json.dump(OUT, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
print(json.dumps({k: OUT[k] for k in ("contrast_A10_adds_to_up", "contrast_up_adds_to_A10", "by_year")}, indent=1, ensure_ascii=False))
