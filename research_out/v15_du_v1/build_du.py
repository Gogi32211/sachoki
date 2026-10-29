"""V15_DU_V1 — 💥15m O / C / M per (symbol, session) for EVERY symbol in the Massive 1m archive (A ≤ 2021, B ≥ 2022, C survivors),
same SQL as state_level_fair_v1/v15_build.py (which matches the app's 15m DB at 99.9 %). No outcomes. → data/v15_all.parquet"""
import os, glob, time, duckdb, pandas as pd
M1 = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"; H = os.path.dirname(os.path.abspath(__file__))
T0 = time.time(); log = lambda s: print(f"[{time.time() - T0:6.0f}s] {s}", flush=True)
c = duckdb.connect(); c.execute("SET memory_limit='6GB'"); c.execute("SET threads=6"); c.execute("SET TimeZone='UTC'")
files = [f for f in glob.glob(f"{M1}/A/*/*.parquet") if int(os.path.basename(f)[:4]) <= 2021] + \
        [f for f in glob.glob(f"{M1}/B/*/*.parquet") if int(os.path.basename(f)[:4]) >= 2022] + glob.glob(f"{M1}/C/*/*.parquet")
syms = sorted({f.split("/")[-2] for f in files}); by = {}
for f in files: by.setdefault(f.split("/")[-2], []).append(f)
log(f"files {len(files)} symbols {len(syms)}")
os.makedirs(f"{H}/data/parts", exist_ok=True); n = 0
for i in range(0, len(syms), 150):
    out = f"{H}/data/parts/p{i:05d}.parquet"
    if os.path.exists(out): continue
    fl = [f for s in syms[i:i + 150] for f in by[s]]
    lst = "[" + ",".join("'" + f.replace("'", "''") + "'" for f in fl) + "]"
    df = c.execute(f"""
      WITH r AS (SELECT split_part(filename, '/', -2) sym, timezone('America/New_York', to_timestamp(t / 1000)) et, v
                 FROM read_parquet({lst}, filename = true, union_by_name = true) WHERE v > 0),
      s AS (SELECT sym, et::DATE d, (hour(et) * 60 + minute(et) - 570) // 15 blk, sum(v) v FROM r
            WHERE hour(et) * 60 + minute(et) >= 570 AND hour(et) * 60 + minute(et) < 960 GROUP BY 1, 2, 3),
      g AS (SELECT sym, d, count(*) n, sum(v) sv, arg_min(v, blk) vf, arg_max(v, blk) vl, min(blk) b0, max(blk) b1 FROM s GROUP BY 1, 2 HAVING count(*) >= 3),
      mm AS (SELECT s.sym, s.d, max(s.v) mx FROM s JOIN g USING (sym, d) WHERE s.blk > g.b0 AND s.blk < g.b1 GROUP BY 1, 2)
      SELECT g.sym, CAST(g.d AS VARCHAR) d, g.vf / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) o, g.vl / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) c,
             mm.mx / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) m
      FROM g LEFT JOIN mm USING (sym, d)""").fetchdf()
    df.to_parquet(out, index=False); n += len(df); log(f"symbols {min(i + 150, len(syms))}/{len(syms)} sessions {n:,}")
A = duckdb.sql(f"SELECT * FROM '{H}/data/parts/*.parquet' QUALIFY row_number() OVER (PARTITION BY sym, d ORDER BY o) = 1").fetchdf()
A.to_parquet(f"{H}/data/v15_all.parquet", index=False); log(f"written {len(A):,} sessions")
