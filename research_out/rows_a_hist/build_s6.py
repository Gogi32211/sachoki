"""ROWS_A_HIST stage 6 — CONF on the 20-year era from research_out/conf_hist_v1/data/conf_hist.parquet (backend/conf_score.py
unchanged over the stitched DB, parity 127/127 with the live row; tickers = the 20-year DB's). Token rule = the prod one
(research_out/cooccur_v3/run.py EXTRA["CONF"]): conf ≥ 10 → conf≥10 · 5-10 → conf5-10 · 2-5 → conf2-5. Dates 2004-01-02 … 2021-12-31.
NB the CONF cells were chosen on 2021-26, so 2004-21 is out of sample for them (CONF_HIST_V1 0/3).
usage: backend/.venv/bin/python research_out/rows_a_hist/build_s6.py"""
import os, sys, duckdb
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, f"{ROOT}/backend")
from hist_build import era
OUT = os.environ.get("ROWSA_OUT") or era.TABLE
SRC = f"{era.R1D}/conf_fill.parquet" if era.FILL else f"{ROOT}/research_out/conf_hist_v1/data/conf_hist.parquet"   # fill: conf_hist_v1/build.py --fill
c = duckdb.connect()
c.execute(f"""copy (select ticker, d date, 'CONF' "row",
                case when conf >= 10 then 'conf≥10' when conf >= 5 then 'conf5-10' else 'conf2-5' end token
              from '{SRC}'
              where d between '{era.LO}' and '{era.HI_D}' and conf >= 2 order by ticker, d)
          to '{OUT}/rowsA_s6_conf.parquet' (format parquet)""")
print(c.execute(f"select token, count(*) from '{OUT}/rowsA_s6_conf.parquet' group by 1 order by 1").fetchall())
