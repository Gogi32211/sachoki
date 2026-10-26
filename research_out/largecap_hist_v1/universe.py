"""LARGECAP_HIST_V1 universe: point-in-time top-500 by 60-day median dollar volume (close x volume, close >= 5), known at
the close of each day (window ends on the day). Outcome-free; written to largecap_universe.parquet (ticker, d, rk)."""
import duckdb, sys
HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist.parquet"; OUT = sys.argv[1] if len(sys.argv) > 1 else "largecap_universe.parquet"
duckdb.connect().execute(f"""
COPY (
  WITH b AS (SELECT ticker, d, close, close * volume dv FROM read_parquet('{HIST}')),
       m AS (SELECT ticker, d, close, median(dv) OVER (PARTITION BY ticker ORDER BY d ROWS 59 PRECEDING) mdv,
                    count(*) OVER (PARTITION BY ticker ORDER BY d ROWS 59 PRECEDING) n FROM b),
       r AS (SELECT ticker, d, rank() OVER (PARTITION BY d ORDER BY mdv DESC) rk FROM m WHERE n = 60 AND close >= 5)
  SELECT * FROM r WHERE rk <= 500) TO '{OUT}' (FORMAT PARQUET)""")
print("written", OUT)
