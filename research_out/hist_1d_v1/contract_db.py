"""Data contract: the 20-year studio DB (studio_analytics_hist.duckdb, universe 'hist') vs the production DB on the
overlap 2021-07-01..2021-12-31. Same signal code on both sides, so after warm-up the codes should agree; differences
come only from history length (production rows started 2021-05 with a 200-bar warm-up). Writes contract_db.json."""
import json, os, sys
import duckdb, pandas as pd
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from studio.paths import ANALYTICS_DB
from studio.db import UNIVERSE_PRIORITY_SQL as U

H = os.path.dirname(os.path.abspath(__file__))
HIST_DB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
CAT = ["t_sig", "z_sig", "l_sig", "vol_bucket", "composite_full_suffix", "bar_body_wick", "bar_gap_range", "bar_line5", "wyc_phase"]
NUM = ["close", "rsi_14", "atr_14", "avg_vol_20d", "turbo_score"]
c = duckdb.connect(HIST_DB, read_only=True)
have = {r[0] for r in c.execute("DESCRIBE bars").fetchall()}
cols = [x for x in CAT + NUM if x in have]
Hh = c.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, {', '.join(cols)} FROM bars
                   WHERE date BETWEEN DATE '2021-07-01' AND DATE '2021-12-31' AND ticker NOT LIKE '%~%'""").fetchdf()
info = {"rows_total": c.execute("SELECT count(*) FROM bars").fetchone()[0], "series": c.execute("SELECT count(DISTINCT ticker) FROM bars").fetchone()[0],
        "first": str(c.execute("SELECT min(date) FROM bars").fetchone()[0]), "last": str(c.execute("SELECT max(date) FROM bars").fetchone()[0]),
        "null_share": {x: round(float(c.execute(f'SELECT avg(("{x}" IS NULL)::INT) FROM bars').fetchone()[0]), 3) for x in cols}}
c.close()
p = duckdb.connect(ANALYTICS_DB, read_only=True)
P = p.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, {', '.join(cols)} FROM bars WHERE universe<>'index'
                  AND date BETWEEN DATE '2021-07-01' AND DATE '2021-12-31'
                  QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1""").fetchdf(); p.close()
J = Hh.merge(P, on=["ticker", "d"], suffixes=("_h", "_p"))
res = {"overlap_rows": int(len(J)), "tickers": int(J.ticker.nunique()), "agree_%": {}, "num_med_abs_rel_%": {}}
late = J[J.d >= "2021-10-01"]                       # production warm-up is complete by then
for x in CAT:
    if x in cols:
        a, b = late[f"{x}_h"].fillna("").astype(str), late[f"{x}_p"].fillna("").astype(str)
        res["agree_%"][x] = round(float((a == b).mean() * 100), 2)
for x in NUM:
    if x in cols:
        a, b = pd.to_numeric(late[f"{x}_h"], errors="coerce"), pd.to_numeric(late[f"{x}_p"], errors="coerce")
        res["num_med_abs_rel_%"][x] = round(float(((a - b).abs() / b.abs().replace(0, float("nan"))).median() * 100), 3)
res["db"] = info
json.dump(res, open(f"{H}/contract_db.json", "w"), indent=1, default=str)
print(json.dumps(res, indent=1, default=str))
