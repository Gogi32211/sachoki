"""MTF_CONF0_PERSIST_V1 features (no outcomes read).
conf  = mtf_score_conf of the bar from the stored V4 keys x_mtf_conf_0..3 (defined only on daily buy_score >= 60 bars; NaN otherwise)
cov   = the ticker has 15m bars on that day (studio_15m.duckdb, read-only). v4_history_build codes a ticker WITHOUT intraday data as
        conf 0 (empty confirmation sets) — that is a coverage / liquidity proxy, so uncovered bars must leave both arms.
        (4h / 1h DBs are locked by the backend; the intraday universe is the same 3,203 tickers on all three TFs.)
Writes data/conf.parquet (ticker, date, conf, cov) and prints the contract checks.
usage: backend/.venv/bin/python research_out/mtf_conf0_persist_v1/features.py"""
import os
import duckdb
import numpy as np
import pandas as pd

H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
S = pd.read_parquet(f"{ROOT}/data/v4_signals.parquet", columns=["ticker", "date", "v4_keys"])
dup = int(S.duplicated(["ticker", "date"]).sum())
k = S.v4_keys.fillna("")
conf = np.full(len(S), np.nan)
for v in range(4):
    conf[k.str.contains(rf"(?:^| )x_mtf_conf_{v}(?: |$)", regex=True).to_numpy()] = v
c = duckdb.connect(f"{ROOT}/data/studio_15m.duckdb", read_only=True)
C = c.execute("select distinct ticker, strftime(CAST(date AS TIMESTAMP), '%Y-%m-%d') d from bars").fetchdf(); c.close()
cov = pd.MultiIndex.from_frame(S[["ticker", "date"]]).isin(pd.MultiIndex.from_frame(C))
out = S[["ticker", "date"]].assign(conf=conf, cov=cov)
out.to_parquet(f"{H}/data/conf.parquet", index=False)
d = out[out.conf.notna()]
print("bars", len(S), "dup", dup, "conf defined", len(d), "covered share (all bars)", round(float(cov.mean()), 3))
print("conf distribution | covered:", d[d["cov"]].conf.value_counts(normalize=True).round(3).sort_index().to_dict(),
      "| NOT covered:", d[~d["cov"]].conf.value_counts(normalize=True).round(3).sort_index().to_dict(), "n not covered", int((~d["cov"]).sum()))
print("conf defined by year", d.groupby(d.date.str[:4]).size().to_dict())
