"""Append low_eq / high_eq to the analysis pivot files (parquet + csv.gz) of the 1D / 1H atlas (1W was done inline 2026-10-28).
equal = the pivot price equals the previous pivot of that side (the app counts it as LL / LH); taken from data/windows (written by
build.py / write_windows.py), joined on ticker + bar time. Rows of the pivot file that have no window (1D: the DB drifted −0.009 % after the
export) get NULL, and the count is printed. Row count and order are kept. usage: python add_eq_pivots.py 1D | 1H"""
import sys, os, duckdb
RO = "/Users/sachoki/Desktop/sachoki-desktop/research_out"; TF = sys.argv[1]
d, piv, key, wkey = {"1D": (f"{RO}/tz7_codes_v1/data", "pivots_7x8", "date", "date"),
                    "1H": (f"{RO}/tz7_codes_1h_v1/data", "pivots_7x9", "ts", "ts")}[TF]
c = duckdb.connect(); c.execute("SET memory_limit='4GB'"); c.execute(f"SET temp_directory='{d}/duck_tmp'"); c.execute("SET preserve_insertion_order=true")
cols = [r[0] for r in c.execute(f"DESCRIBE SELECT * FROM '{d}/{piv}.parquet'").fetchall()]
if "low_eq" in cols: raise SystemExit("already has low_eq")
c.execute(f"""CREATE TABLE P AS SELECT p.*, w.low_eq, w.high_eq FROM (SELECT *, row_number() OVER () rn FROM '{d}/{piv}.parquet') p
  LEFT JOIN (SELECT ticker, {wkey}::VARCHAR k, low_eq, high_eq FROM '{d}/windows/*.parquet' WHERE low_lab > 0 OR high_lab > 0) w
  ON p.ticker = w.ticker AND p.{key}::VARCHAR = w.k ORDER BY rn""")
n0 = c.execute(f"SELECT count(*) FROM '{d}/{piv}.parquet'").fetchone()[0]
r = c.execute("""SELECT count(*), count(DISTINCT rn), sum((low_eq IS NULL)::INT), sum((low_type = 'LL' AND low_eq)::INT), sum((low_type = 'LL')::INT),
                 sum((high_type = 'LH' AND high_eq)::INT), sum((high_type = 'LH')::INT), sum((low_eq AND low_type <> 'LL')::INT) FROM P""").fetchone()
print(TF, "rows", n0, "joined", r[0], "distinct", r[1], "no window", r[2], "| equal LL", r[3], "of", r[4], "| equal LH", r[5], "of", r[6], "| eq on non-LL", r[7], flush=True)
assert r[0] == n0 == r[1] and r[7] == 0
c.execute(f"COPY (SELECT * EXCLUDE (rn) FROM P ORDER BY rn) TO '{d}/{piv}.tmp.parquet' (FORMAT parquet, COMPRESSION zstd)")
c.execute(f"COPY (SELECT * EXCLUDE (rn) FROM P ORDER BY rn) TO '{d}/{piv}.tmp.csv.gz' (HEADER, COMPRESSION gzip)")
os.replace(f"{d}/{piv}.tmp.parquet", f"{d}/{piv}.parquet"); os.replace(f"{d}/{piv}.tmp.csv.gz", f"{d}/{piv}.csv.gz"); print("written", flush=True)
