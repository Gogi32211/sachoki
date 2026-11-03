"""RARE_SEQ_V1 tokens — reads NO outcome columns.
data/keys.parquet  : ticker, date, id1..id3 (dense ids of the F1/F2/F3 keys, NULL where incomplete), keep1..keep3
                     (False = the same key fired on the same ticker within the previous 5 of its bars → repeat, dropped)
data/dict_F*.parquet: id → key text."""
import os, duckdb
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
os.makedirs(f"{H}/data", exist_ok=True)
c = duckdb.connect(); c.execute("SET preserve_insertion_order=false")
c.execute(f"ATTACH '{ROOT}/data/studio_1d_20y.duckdb' AS h (READ_ONLY)")
c.execute("""CREATE TEMP TABLE k AS
WITH b AS (SELECT ticker, date, COALESCE(NULLIF(t_sig,''), NULLIF(z_sig,'')) tz, NULLIF(l_sig,'') l, NULLIF(bar_line5,'') f,
                  CAST(floor(rsi_14 / 10) AS INT) r
           FROM h.bars WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1),
w AS (SELECT ticker, date, row_number() OVER p rn, tz, l, f, r,
             lag(tz,1) OVER p tz1, lag(l,1) OVER p l1, lag(f,1) OVER p f1,
             lag(tz,2) OVER p tz2, lag(l,2) OVER p l2, lag(f,2) OVER p f2, lag(r,2) OVER p r2
      FROM b WINDOW p AS (PARTITION BY ticker ORDER BY date)),
k1 AS (SELECT ticker, date, rn,
        CASE WHEN tz2 IS NOT NULL AND tz1 IS NOT NULL AND tz IS NOT NULL AND l2 IS NOT NULL AND l1 IS NOT NULL AND l IS NOT NULL
             THEN tz2||l2||'>'||tz1||l1||'>'||tz||l END F1, f2, f1, f, r2, r FROM w)
SELECT ticker, CAST(date AS VARCHAR) date, rn, F1,
       CASE WHEN F1 IS NOT NULL AND f2 IS NOT NULL AND f1 IS NOT NULL AND f IS NOT NULL THEN F1||'|'||f2||'>'||f1||'>'||f END F2,
       CASE WHEN F1 IS NOT NULL AND f2 IS NOT NULL AND f1 IS NOT NULL AND f IS NOT NULL AND r2 IS NOT NULL AND r IS NOT NULL
            THEN F1||'|'||f2||'>'||f1||'>'||f||'|R'||r2||'>R'||r END F3
FROM k1 WHERE F1 IS NOT NULL""")
sel = []
for f in ("F1", "F2", "F3"):
    i = f[1]
    c.execute(f"CREATE TEMP TABLE d{i} AS SELECT {f} AS key, row_number() OVER (ORDER BY {f}) - 1 AS id FROM (SELECT DISTINCT {f} FROM k WHERE {f} IS NOT NULL)")
    c.execute(f"COPY d{i} TO '{H}/data/dict_{f}.parquet' (FORMAT parquet)")
    sel.append(f"d{i}.id AS id{i}, (k.rn - lag(k.rn) OVER (PARTITION BY k.ticker, k.{f} ORDER BY k.date)) IS NULL OR "
               f"(k.rn - lag(k.rn) OVER (PARTITION BY k.ticker, k.{f} ORDER BY k.date)) > 5 AS keep{i}")
c.execute(f"""COPY (SELECT k.ticker, k.date, {', '.join(sel)} FROM k
  LEFT JOIN d1 ON k.F1 = d1.key LEFT JOIN d2 ON k.F2 = d2.key LEFT JOIN d3 ON k.F3 = d3.key) TO '{H}/data/keys.parquet' (FORMAT parquet)""")
print(c.execute(f"SELECT count(*), count(id2), count(id3), max(id1)+1, max(id2)+1, max(id3)+1, avg(keep1::int), avg(keep2::int), avg(keep3::int) FROM '{H}/data/keys.parquet'").fetchall())
print(c.execute(f"SELECT count(*) - count(DISTINCT (ticker, date)) dup FROM '{H}/data/keys.parquet'").fetchall())
