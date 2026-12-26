"""hist_build/fill_app.py — the rows of the FILL days the Superchart reads per ticker → data/fill/app/<store>.parquet (same columns as the app's own
store, key = raw symbol, only days of missing.parquet, never a (ticker, date) the app's store holds). Read next to the store by studio/fill_paths.py."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import duckdb
D = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "data"); F = f"{D}/fill"; OUT = f"{F}/app"
os.makedirs(OUT, exist_ok=True); con = duckdb.connect(); con.execute("set memory_limit='3GB'")
con.execute("create table m as select chain, sym, cast(d as varchar)[:10] d from read_parquet('/Volumes/QUANT_RESEARCH/source_data/fill_1d/missing.parquet')")
for s in ("lbal", "lvx", "ovdmap", "vol7", "pv_multi", "shapectx", "vol_echo", "v4"):
    live, src, out = f"{D}/{s}_signals.parquet", f"{F}/{'v4_signals_hist' if s == 'v4' else s + '_signals'}.parquet", f"{OUT}/{s}_signals.parquet"
    con.execute(f"""copy (select f.* replace (m.sym as ticker) from read_parquet('{src}') f join m on f.ticker = m.chain and cast(f.date as varchar)[:10] = m.d
                    where not exists (select 1 from read_parquet('{live}') a where a.ticker = m.sym and cast(a.date as varchar)[:10] = m.d) order by 1, 2)
                    to '{out}.tmp' (format parquet, row_group_size 20000)""")
    q = f"select count(*), count(distinct ticker), count(*) - count(distinct (ticker, date)) from read_parquet('{out}.tmp')"
    n, t, dup = con.execute(q).fetchone(); a, b = (con.execute(f"describe select * from read_parquet('{p}')").fetchall() for p in (live, out + ".tmp"))
    assert not dup and [x[:2] for x in a] == [x[:2] for x in b], s
    os.replace(out + ".tmp", out); print(s, "rows", n, "stocks", t, f"{os.path.getsize(out) / 1e6:.0f} MB", flush=True)

# the daily rows themselves (every column of the app's `bars`), the ▽△ store and the Edge codes, for the rows the chart computes from `bars`
con.execute("attach '/Volumes/QUANT_RESEARCH/source_data/fill_1d/studio_analytics_fill.duckdb' as fb (read_only)")
con.execute(f"attach '{D}/studio_analytics.duckdb' as app (read_only)")
con.execute("""create table seam as with f as (select m.sym ticker, max(b.date) ld, arg_max(b.close, b.date) c from fb.main.bars b join m on b.ticker = m.chain and cast(b.date as varchar)[:10] = m.d where not exists (select 1 from app.main.bars x where x.ticker = m.sym and x.date = b.date and x.universe <> 'index') group by 1),
    a as (select ticker, min(date) fd, max(date) xd, arg_min(open, date) o from app.main.bars where universe <> 'index' and ticker in (select ticker from f) group by 1)
    select f.ticker, fd > ld + 7 or abs(o / nullif(c, 0) - 1) > .3 or fd < ld as bad from f join a using (ticker)""")
print("stocks the app also holds, and those left out of `bars`:", con.execute("select count(*), sum(bad::int) from seam").fetchone(), flush=True)
for name, sel in (
        ("bars", f"select b.* replace (m.sym as ticker, s.ultra_score as ultra_score, s.ultra_score_v3 as ultra_score_v3, s.buy_score as buy_score) from fb.main.bars b "
                 "join m on b.ticker = m.chain and cast(b.date as varchar)[:10] = m.d "
                 f"left join (select ticker, date[:10] d, max(ultra_score) ultra_score, max(ultra_score_v3) ultra_score_v3, max(buy_score) buy_score from read_parquet('{F}/score_hist_part*.parquet') group by 1, 2) s "
                 "on s.ticker = m.chain and s.d = m.d "
                 "where not exists (select 1 from app.main.bars a where a.ticker = m.sym and a.date = b.date and a.universe <> 'index') "
                 # rows that run on into another company or after a break would change the rolling values of the app's own days
                 "and m.sym not in (select ticker from seam where bad)"),
        ("tz_codes", "select m.sym as ticker, m.d, coalesce(nullif(b.t_sig,''), nullif(b.z_sig,'')) tz, nullif(b.l_sig,'') lsig from fb.main.bars b "      # zone_pcross_store
                     "join m on b.ticker = m.chain and cast(b.date as varchar)[:10] = m.d where m.d >= '2022-01-01'"),
        ("anatomy_signals", f"select f.* replace (m.sym as ticker) from read_parquet('{F}/anatomy_signals.parquet') f join m on f.ticker = m.chain and cast(f.date as varchar)[:10] = m.d "
                 f"where not exists (select 1 from read_parquet('{D}/anatomy_signals.parquet') a where a.ticker = m.sym and cast(a.date as varchar)[:10] = m.d)"),
        ("edges", f"select m.sym as ticker, m.d, f.codes from read_parquet('{F}/edge_codes_hist.parquet') f join m on f.ticker = m.chain and cast(f.d as varchar)[:10] = m.d")):
    out = f"{OUT}/{name}.parquet"
    con.execute(f"copy ({sel} order by 1, 2) to '{out}.tmp' (format parquet, row_group_size 20000)")
    n, t = con.execute(f"select count(*), count(distinct ticker) from read_parquet('{out}.tmp')").fetchone(); assert n
    os.replace(out + ".tmp", out); print(name, "rows", n, "stocks", t, f"{os.path.getsize(out) / 1e6:.0f} MB", flush=True)
