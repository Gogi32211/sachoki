"""MORNING_FWD_V1 audit input — first-hour table (NO outcomes): for every Book21 ok (liquid-500) row t, the ENTRY day D[t+1]'s
15m open of bar 1 (o1), close of bar 4 (c4 = 10:30), last close (cl) and bar count, by position in the day as feats() does
(hist_15m.duckdb ≤ 2021, UTC; bars_from_1m ≥ 2022). Output data/fh.parquet (sym, d, o1, c4, cl, nb).
usage (repo root): nice -n 10 backend/.venv/bin/python research_out/morning_fwd_v1/fh_table.py"""
import os, sys, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import logging; logging.disable(logging.WARNING)
from book2 import Book21
DB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_15m.duckdb"; M1 = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/15m"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; E_ = bk.ends_of; idx = np.arange(n)
sym = bk.B["sym"].to_numpy().astype(str)
r = np.flatnonzero(bk.ok & (idx + 1 < E_))
P = pd.DataFrame({"sym": sym[r + 1], "d": D[r + 1]}).drop_duplicates()
log("entry-day pairs", len(P), "| syms", P.sym.nunique())
os.makedirs(f"{H}/data", exist_ok=True); out = []
con = duckdb.connect(DB, read_only=True); con.execute("SET threads TO 4"); con.execute("SET memory_limit='4GB'")
for y in range(2004, 2022):
    Q = P[P.d.str[:4] == str(y)]
    if not len(Q): continue
    con.register("q", pd.DataFrame({"ticker": Q.sym.unique()}))
    A = con.execute(f"""SELECT ticker AS sym, CAST(CAST(date AS DATE) AS VARCHAR) AS d, arg_min(open, date) AS o1,
                           max(close) FILTER (WHERE rn = 4) AS c4, arg_max(close, date) AS cl, count(*) AS nb
                        FROM (SELECT ticker, date, open, close, row_number() OVER (PARTITION BY ticker, CAST(date AS DATE) ORDER BY date) AS rn
                              FROM bars WHERE date >= '{y}-01-01' AND date < '{y + 1}-01-01' AND ticker IN (SELECT ticker FROM q))
                        GROUP BY 1, 2""").fetchdf()
    A = A.merge(Q, on=["sym", "d"], how="inner"); out.append(A); log(y, "pairs", len(Q), "found", len(A))
con.close()
Q = P[P.d >= "2022-01-01"]; got = 0
for s_, g in Q.groupby("sym"):
    fp = f"{M1}/{s_}.parquet"
    if not os.path.exists(fp): continue
    S = pd.read_parquet(fp, columns=["day", "b", "open", "close"]); S["day"] = S.day.astype(str)
    S = S[S.day.isin(set(g.d))].sort_values(["day", "b"])
    if not len(S): continue
    S["rn"] = S.groupby("day").cumcount() + 1
    a = S.groupby("day").agg(o1=("open", "first"), cl=("close", "last"), nb=("b", "size")).join(S[S.rn == 4].set_index("day").close.rename("c4"))
    a = a.reset_index().rename(columns={"day": "d"}); a.insert(0, "sym", s_); out.append(a); got += len(a)
log("2022+ pairs", len(Q), "found", got)
F = pd.concat(out, ignore_index=True)[["sym", "d", "o1", "c4", "cl", "nb"]]
assert not F.duplicated(["sym", "d"]).any()
F.to_parquet(f"{H}/data/fh.parquet", index=False); log("saved", len(F), "| by year found share",
    (F.d.str[:4].value_counts() / P.d.str[:4].value_counts()).round(3).sort_index().to_dict())
