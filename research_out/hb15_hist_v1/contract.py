"""HB15_HIST_V1 data contract (spec 'data_contract'): our 1m-built day-min 15m RSI vs the app's own cache on 2021-08..12.
No outcome is read. Writes CONTRACT.json. usage: backend/.venv/bin/python research_out/hb15_hist_v1/contract.py"""
import os, json
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__))
APP = "/Users/sachoki/Desktop/sachoki-desktop/data/m15_dayrsi.duckdb"
M = pd.read_parquet(f"{H}/data/m15_daymin.parquet")
M = M[(M.d >= "2021-08-01") & (M.d <= "2021-12-31") & ~M.series.str.contains("~")].rename(columns={"series": "ticker", "rsi15": "ours"})
c = duckdb.connect(APP, read_only=True)
A = c.execute("select ticker, d, rsi15 app from day_rsi where d between '2021-08-01' and '2021-12-31'").fetchdf()
J = M.merge(A, on=["ticker", "d"]); diff = (J.ours - J.app).abs()
to, ta = J.ours <= 28, J.app <= 28; jac = float((to & ta).sum() / max((to | ta).sum(), 1))
res = {"window": ["2021-08-01", "2021-12-31"], "matched": int(len(J)), "tickers": int(J.ticker.nunique()),
       "share_abs_le_3": round(float((diff <= 3).mean()), 4), "median_abs_diff": round(float(diff.median()), 3),
       "p90_abs_diff": round(float(diff.quantile(0.9)), 3), "trigger_ours": int(to.sum()), "trigger_app": int(ta.sum()),
       "trigger_jaccard": round(jac, 4)}
res["pass"] = bool(res["matched"] >= 50000 and res["share_abs_le_3"] >= 0.90 and res["trigger_jaccard"] >= 0.70)
res["verdict"] = "PASS" if res["pass"] else "FAIL -> study STOPPED (spec data_contract)"
json.dump(res, open(f"{H}/CONTRACT.json", "w"), indent=1, ensure_ascii=False); print(json.dumps(res, indent=1, ensure_ascii=False))
