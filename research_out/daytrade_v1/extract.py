"""DAYTRADE_V1 inputs — selection only, no trade outcome computed.
data/day.parquet (key, d, RTH ohlcv, first-5m ohlcv) -> data/cand.parquet (top-20 RVOL5 per day) -> data/bars.parquet (their RTH 1m bars) + data/etf.parquet"""
import os, time, glob, duckdb, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
R = "/Volumes/QUANT_RESEARCH/source_data"; M = f"{R}/massive/intraday_1m"
HALF = {"2022-11-25", "2023-07-03", "2023-11-24", "2024-07-03", "2024-11-29", "2024-12-24", "2025-07-03", "2025-11-28", "2025-12-24", "2026-11-27", "2026-12-24"}
q = duckdb.connect(); q.execute("SET TimeZone='UTC'; SET threads=5; SET memory_limit='4GB'"); q.execute(f"SET temp_directory='{R}/tmp_duck_daytrade'")
frame = set(q.sql(f"select distinct sym from '{R}/hist_1d/bars_hist_2026_stitched.parquet' where d>='2021-12-01'").df().sym)
SRC = """select regexp_extract(filename,'/([ABC]/[^/]+)/[0-9]{4}\\.parquet$',1) as key, timezone('America/New_York',to_timestamp(t/1000)) as ts,t,o,h,l,c,v,vw from read_parquet(?,filename=true)"""
def files(y, keys=None):
    out = []
    for s in "BC":
        for k in sorted(os.listdir(f"{M}/{s}")):
            p = f"{M}/{s}/{k}/{y}.parquet"
            if (k in frame if keys is None else f"{s}/{k}" in keys) and os.path.exists(p) and os.path.getsize(p) > 1500: out.append(p)
    return out
if not os.path.exists(f"{H}/data/day.parquet"):
    P = []
    for y in range(2022, 2027):
        F = files(y)
        for i in range(0, len(F), 1500):
            P.append(q.execute(f"""with m as (select *,hour(ts)*60+minute(ts) as mi,cast(ts as date) as d from ({SRC}))
              select key,cast(d as varchar) as d,arg_min(o,t) as o,max(h) as h,min(l) as l,arg_max(c,t) as c,sum(v) as v,count(*) as n,
              arg_min(o,t) filter (where mi<575) as o5,max(h) filter (where mi<575) as h5,min(l) filter (where mi<575) as l5,arg_max(c,t) filter (where mi<575) as c5,
              coalesce(sum(v) filter (where mi<575),0) as v5 from m where mi between 570 and 959 group by 1,2""", [F[i:i+1500]]).df())
        log(y, "files", len(F), "rows", sum(map(len, P)))
    pd.concat(P, ignore_index=True).to_parquet(f"{H}/data/day.parquet")
D = pd.read_parquet(f"{H}/data/day.parquet"); D["sym"] = D.key.str[2:]
D = D.sort_values(["sym", "d", "key"]).drop_duplicates(["sym", "d"]).sort_values(["key", "d"]).reset_index(drop=True)
assert not D.duplicated(["sym", "d"]).any()
S = q.sql(f"select ticker,execution_date as e,split_to/split_from as f from '{R}/massive/splits/splits_all.parquet' where execution_date<='2026-12-22' and execution_date>='2022-01-03' and split_from>0 and split_to>0").df()
D["F"] = 1.0
G = D.groupby("sym").indices
for r in S.itertuples():
    ix = G.get(r.ticker)
    if ix is not None: ix = ix[D.d.values[ix] < r.e]; D.iloc[ix, D.columns.get_loc("F")] *= r.f
g = D.groupby("key", sort=False); D["pc"] = g.c.shift(1)
tr = np.maximum(D.h, D.pc.fillna(D.h)) - np.minimum(D.l, D.pc.fillna(D.l)); D["tr"] = tr; D["vt"] = D.v / D.F
for a, b in (("tr", "atr"), ("v5", "m5"), ("vt", "adv")): D[b] = D.groupby("key", sort=False)[a].transform(lambda x: x.shift(1).rolling(14, min_periods=14).mean())
D["rvol5"] = D.v5 / D.m5.where(D.m5 > 0); D["px"] = D.o * D.F
ok = (D.px >= 5) & (D.adv >= 1e6) & (D.atr > 0) & D.rvol5.gt(0) & D.o5.notna() & (np.log(D.o / D.pc).abs() <= np.log(2.5)) & ~D.d.isin(HALF)
E = D[ok].copy(); E["rk"] = E.groupby("d").rvol5.rank(ascending=False, method="first"); C = E[E.rk <= 20].reset_index(drop=True)
C.to_parquet(f"{H}/data/cand.parquet")
log("eligible rows", len(E), "median/day", int(E.groupby("d").size().median()), "| cand", len(C), "days", C.d.nunique(), "syms", C.sym.nunique(), "delisted share %.3f" % C.key.str.startswith("C").mean(), "| rvol5 med", round(C.rvol5.median(), 2))
print("ETF-like in universe:", [s for s in ("TQQQ", "SQQQ", "SOXL", "UVXY", "TSLL", "NVDL", "GLD") if s in set(E.sym)], "| by year", C.groupby(C.d.str[:4]).size().to_dict())
P = []
for y in range(2022, 2027):
    c = C[C.d.str[:4] == str(y)][["key", "d"]]; q.register("cc", c); F = files(y, set(c.key))
    P.append(q.execute(f"""with m as (select *,hour(ts)*60+minute(ts) as mi,cast(cast(ts as date) as varchar) as d from ({SRC}))
       select m.key,m.d,mi::smallint as mi,o,h,l,c,v,vw from m join cc on m.key=cc.key and m.d=cc.d where mi between 570 and 959""", [F]).df()); log("bars", y, len(P[-1]))
B = pd.concat(P, ignore_index=True).drop_duplicates(["key", "d", "mi"]).sort_values(["key", "d", "mi"]); B.to_parquet(f"{H}/data/bars.parquet")
F = [f"{M}/B/{s}/{y}.parquet" for s in ("SPY", "QQQ") for y in range(2022, 2027)]
X = q.execute(f"""with m as (select *,hour(ts)*60+minute(ts) as mi,cast(cast(ts as date) as varchar) as d from ({SRC})) select key,d,mi::smallint as mi,o,h,l,c,v,vw from m where mi between 570 and 959 order by 1,2,3""", [F]).df()
X.to_parquet(f"{H}/data/etf.parquet"); log("etf", len(X), "done")
