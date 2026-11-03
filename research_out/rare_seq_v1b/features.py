"""RARE_SEQ_V1B tokens (corrected) — reads NO outcome columns. No two column names differ only by case (DuckDB is case-insensitive).
data/keys.parquet  : ticker, date, id1..id3 (dense ids of the F1/F2/F3 keys, NULL where incomplete), keep1..keep3
data/dict_F*.parquet: id → key text."""
import os, duckdb
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
os.makedirs(f"{H}/data", exist_ok=True)
c = duckdb.connect(); c.execute("SET preserve_insertion_order=false")
c.execute(f"ATTACH '{ROOT}/data/studio_1d_20y.duckdb' AS h (READ_ONLY)")
c.execute("""CREATE TEMP TABLE k AS
WITH b AS (SELECT ticker, date, COALESCE(NULLIF(t_sig,''), NULLIF(z_sig,'')) tz_0, NULLIF(l_sig,'') lc_0, NULLIF(bar_line5,'') ln_0,
                  CAST(floor(rsi_14 / 10) AS INT) rb_0
           FROM h.bars WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1),
w AS (SELECT ticker, date, row_number() OVER p rn, tz_0, lc_0, ln_0, rb_0,
             lag(tz_0,1) OVER p tz_1, lag(lc_0,1) OVER p lc_1, lag(ln_0,1) OVER p ln_1,
             lag(tz_0,2) OVER p tz_2, lag(lc_0,2) OVER p lc_2, lag(ln_0,2) OVER p ln_2, lag(rb_0,2) OVER p rb_2
      FROM b WINDOW p AS (PARTITION BY ticker ORDER BY date)),
k1 AS (SELECT ticker, date, rn,
        CASE WHEN tz_2 IS NOT NULL AND tz_1 IS NOT NULL AND tz_0 IS NOT NULL AND lc_2 IS NOT NULL AND lc_1 IS NOT NULL AND lc_0 IS NOT NULL
             THEN tz_2||lc_2||'>'||tz_1||lc_1||'>'||tz_0||lc_0 END key_a, ln_2, ln_1, ln_0, rb_2, rb_0 FROM w)
SELECT ticker, CAST(date AS VARCHAR) date, rn, key_a,
       CASE WHEN key_a IS NOT NULL AND ln_2 IS NOT NULL AND ln_1 IS NOT NULL AND ln_0 IS NOT NULL
            THEN key_a||'|'||ln_2||'>'||ln_1||'>'||ln_0 END key_b,
       CASE WHEN key_a IS NOT NULL AND ln_2 IS NOT NULL AND ln_1 IS NOT NULL AND ln_0 IS NOT NULL AND rb_2 IS NOT NULL AND rb_0 IS NOT NULL
            THEN key_a||'|'||ln_2||'>'||ln_1||'>'||ln_0||'|R'||rb_2||'>R'||rb_0 END key_c
FROM k1 WHERE key_a IS NOT NULL""")
# guard: every F2/F3 key = TZL part | exactly three line5 tokens (| RSI part)
bad = c.execute("""SELECT count(*) FROM k WHERE key_b IS NOT NULL AND
                   (len(string_split(string_split(key_b, '|')[2], '>')) <> 3 OR string_split(key_b, '|')[2] LIKE '%L%>%L%>%L%' AND string_split(key_b, '|')[2] LIKE '%T%')""").fetchone()[0]
assert bad == 0, f"{bad} malformed F2 keys"
sel = []
for i, col in (("1", "key_a"), ("2", "key_b"), ("3", "key_c")):
    c.execute(f"CREATE TEMP TABLE d{i} AS SELECT {col} AS key, row_number() OVER (ORDER BY {col}) - 1 AS id FROM (SELECT DISTINCT {col} FROM k WHERE {col} IS NOT NULL)")
    c.execute(f"COPY d{i} TO '{H}/data/dict_F{i}.parquet' (FORMAT parquet)")
    sel.append(f"d{i}.id AS id{i}, (k.rn - lag(k.rn) OVER (PARTITION BY k.ticker, k.{col} ORDER BY k.date)) IS NULL OR "
               f"(k.rn - lag(k.rn) OVER (PARTITION BY k.ticker, k.{col} ORDER BY k.date)) > 5 AS keep{i}")
c.execute(f"""COPY (SELECT k.ticker, k.date, {', '.join(sel)} FROM k
  LEFT JOIN d1 ON k.key_a = d1.key LEFT JOIN d2 ON k.key_b = d2.key LEFT JOIN d3 ON k.key_c = d3.key) TO '{H}/data/keys.parquet' (FORMAT parquet)""")
print(c.execute(f"SELECT count(*), count(id2), count(id3), max(id1)+1, max(id2)+1, max(id3)+1 FROM '{H}/data/keys.parquet'").fetchall())
print(c.execute(f"SELECT key FROM '{H}/data/dict_F3.parquet' USING SAMPLE 3").fetchall())
