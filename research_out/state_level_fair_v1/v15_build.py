"""💥15m O/M/C per (ticker, session) from the Massive 1m archive for the cohort tickers (SPEC_V15.md). Writes v15_daily.parquet."""
import os, glob, time, duckdb, numpy as np, pandas as pd
B = "/Users/sachoki/Documents/ChatGPT/Goga/hourly_daily_common_link"; M1 = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"
T0 = time.time(); log = lambda s: print(f"[{time.time() - T0:6.0f}s] {s}", flush=True)
coh = pd.concat([pd.read_parquet(f"{B}/{p}.parquet", columns=["ticker", "ts"]) for p in ["fit", "test1", "test2"]])
first = coh.groupby("ticker").ts.min(); T = sorted(first.index)
c = duckdb.connect(); c.execute("SET memory_limit='6GB'"); c.execute("SET threads=6"); c.execute("SET TimeZone='UTC'")
parts = []; miss = []
for i in range(0, len(T), 200):
    files = []
    for t in T[i:i + 200]:
        y0 = first[t].year - 1
        fs = [f for f in glob.glob(f"{M1}/A/{t}/*.parquet") + glob.glob(f"{M1}/B/{t}/*.parquet")
              if f.endswith(".parquet") and int(os.path.basename(f)[:4]) >= y0
              and ((("/A/" in f) and int(os.path.basename(f)[:4]) <= 2021) or (("/B/" in f) and int(os.path.basename(f)[:4]) >= 2022))]
        if not fs: miss.append(t)
        files += fs
    if not files: continue
    fl = "[" + ",".join("'" + f.replace("'", "''") + "'" for f in files) + "]"
    df = c.execute(f"""
      WITH r AS (SELECT split_part(filename, '/', -2) ticker, timezone('America/New_York', to_timestamp(t / 1000)) et, v
                 FROM read_parquet({fl}, filename = true, union_by_name = true) WHERE v > 0),
      s AS (SELECT ticker, et::DATE d, (hour(et) * 60 + minute(et) - 570) // 15 blk, sum(v) v FROM r
            WHERE hour(et) * 60 + minute(et) >= 570 AND hour(et) * 60 + minute(et) < 960 GROUP BY 1, 2, 3),
      g AS (SELECT ticker, d, count(*) n, sum(v) sv, arg_min(v, blk) vf, arg_max(v, blk) vl, min(blk) b0, max(blk) b1 FROM s GROUP BY 1, 2 HAVING count(*) >= 3),
      mm AS (SELECT s.ticker, s.d, max(s.v) mx FROM s JOIN g USING (ticker, d) WHERE s.blk > g.b0 AND s.blk < g.b1 GROUP BY 1, 2)
      SELECT g.ticker, g.d, g.vf / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) o, g.vl / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) c,
             mm.mx / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) m
      FROM g LEFT JOIN mm USING (ticker, d)""").fetchdf()
    parts.append(df); log(f"tickers {min(i + 200, len(T))}/{len(T)} files {len(files)} sessions {sum(len(p) for p in parts):,}")
V = pd.concat(parts, ignore_index=True).sort_values(["ticker", "d"]).reset_index(drop=True)
g = V.groupby("ticker", sort=False)
V["cnorm"] = g.c.transform(lambda s: s.shift(1).rolling(60, min_periods=40).median())
V["oq"] = g.o.transform(lambda s: s.shift(1).rolling(120, min_periods=60).quantile(.7))
V["mq"] = g.m.transform(lambda s: s.shift(1).rolling(120, min_periods=60).quantile(.7))
V["ts"] = pd.to_datetime(V.d)
V.drop(columns="d").to_parquet("v15_daily.parquet", index=False)
log(f"written {len(V):,} sessions · tickers without 1m files {len(miss)}: {miss[:20]}")
