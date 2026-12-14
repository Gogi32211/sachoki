"""TZ W / TZ M history before the app store's start (2018-01-02): the SAME function the nightly uses (backend/tz_arrows_tf.compute, rules
backend/tz_arrows_tf_rules.json) run over the whole lake → data/hist/tz_arrows_tf_hist.parquet (dates < 2018-01-02). Built once.
usage (repo root): backend/.venv/bin/python research_out/tz_rows_lake/build_tf_hist.py"""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); sys.path.insert(0, f"{ROOT}/backend")
import pandas as pd
import logging; logging.disable(logging.WARNING)
from analytics import paths
from analytics.engine import Store
import tz_arrows_tf as T
t0 = time.time()
A = T.compute(Store.get(), paths, "2004-01-01").drop(columns=["row"])
cur = pd.read_parquet(T.STORE)
ov = A[A.date >= "2018-01-02"].merge(cur, on=["ticker", "date", "tf"], suffixes=("", "_app"))
print("overlap with the app store 2018 →: rows", len(ov), "| code agrees %", round(100 * float((ov.code == ov.code_app).mean()), 3), "| arrow agrees %", round(100 * float((ov.arrow == ov.arrow_app).mean()), 3))
Hh = A[A.date < "2018-01-02"].reset_index(drop=True)
out = f"{ROOT}/data/hist/tz_arrows_tf_hist.parquet"; Hh.to_parquet(out + ".tmp", index=False); os.replace(out + ".tmp", out)
print("hist rows", len(Hh), "dates", Hh.date.min(), "…", Hh.date.max(), {tf: (len(g), int((g.arrow != "").sum())) for tf, g in Hh.groupby("tf")}, f"{time.time() - t0:.0f}s")
