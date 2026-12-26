"""hist_build/fill_input.py — input bars for the FILL store (user 2026-12-26 "ki, sheavse aklebuli nishnebi").

The app DB holds the history only of the symbols it follows today, so the lake's `prod` marks (2021-07 →) miss ~2,750 liquid symbols /
~690k liquid stock-days (VAC before 2025-08, acquired and delisted names, ADRs). Every lake bar of 2021-07-02 … 2025-12-31 that has
no app-DB row and passes the N0.3 floor (close ≥ 8 on the adjusted OR the as-traded basis, $vol ≥ 3M) is a MISSING day.
Unit = the lake chain (`ticker`); history from 2019-01 as warm-up, up to the chain's last missing day.
2026 is left alone on purpose: sealed forward reads collect there.
Writes $FILL/bars_fill.parquet (hist_db_build input) and $FILL/missing.parquet (chain, sym, d) — the only days that may enter the lake."""
import json, os, duckdb
R = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
L = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake"; F = os.environ.get("FILL_DIR", "/Volumes/QUANT_RESEARCH/source_data/fill_1d")
FROM, LO, HI, MIN = "2019-01-02", "2021-07-02", "2025-12-31", 20
os.makedirs(F, exist_ok=True); c = duckdb.connect(); c.execute("set threads=4; set memory_limit='3GB'")
c.execute(f"attach '{R}/data/studio_analytics.duckdb' as p (read_only)")
c.execute(f"""create temp table m as select l.ticker as chain, l.sym, l.d from '{L}/bars_1d.parquet' l
  left join (select distinct ticker, cast(date as varchar)[1:10] d from p.bars where universe <> 'index' and date between '{LO}' and '{HI}') a on a.ticker = l.sym and a.d = l.d
  left join (select k, d, any_value(c_px) c_px from '{L}/traded_px.parquet' where d between '{LO}' and '{HI}' group by 1, 2) t on t.k = l.sym and t.d = l.d
  where l.d between '{LO}' and '{HI}' and a.ticker is null and (l.close >= 8 or coalesce(t.c_px, 0) >= 8) and l.close * l.avg_vol_20d >= 3e6 and l.atr_14 > 0""")
# the lake still types a few hundred ETFs / closed-end funds 'CS' (a stock used the symbol before 2005: TZA, IHI, NVG …). The dated reference
# snapshots of 2022-26 (survivor_2022_26_v1) decide: a symbol traded in 2022+ and absent from their CS / ADRC list is not a stock.
types = json.load(open(f"{R}/research_out/survivor_2022_26_v1/types_2022_26.json"))
c.execute("create temp table ty as select unnest(?) as sym", [list(types)])
n0 = c.execute("select count(*), count(distinct chain) from m").fetchone()
c.execute("delete from m where sym not in (select sym from ty) and sym in (select sym from m where d >= '2022-01-01')")
print("before / after the stock filter", n0, c.execute("select count(*), count(distinct chain) from m").fetchone())
c.execute(f"delete from m where chain in (select chain from m group by 1 having count(*) < {MIN})")
c.execute(f"copy (select * from m order by chain, d) to '{F}/missing.parquet' (format parquet)")
# parity sample: 60 symbols the app DB DOES hold for the whole window go through the same path; their days are written to parity.parquet and never
# enter the lake (n03_marks reads missing.parquet only) — hist_build/fill_parity.py compares them with the app's own marks
c.execute(f"""create temp table s60 as select chain, sym from (select l.ticker as chain, any_value(l.sym) sym, count(*) n, count(distinct l.sym) k,
  count(a.ticker) na, min(l.d) d0 from '{L}/bars_1d.parquet' l left join (select distinct ticker, cast(date as varchar)[1:10] d from p.bars where universe <> 'index') a
  on a.ticker = l.sym and a.d = l.d where l.d between '{LO}' and '{HI}' and l.close >= 8 and l.close * l.avg_vol_20d >= 3e6 group by 1)
  where k = 1 and n > 1100 and na = n and chain = sym and chain not in (select chain from m) order by hash(chain) limit 60""")
c.execute(f"""copy (select l.ticker as chain, l.sym, l.d from '{L}/bars_1d.parquet' l join s60 on s60.chain = l.ticker where l.d between '{LO}' and '{HI}'
  and l.close >= 8 and l.close * l.avg_vol_20d >= 3e6 and l.atr_14 > 0 order by 1, 3) to '{F}/parity.parquet' (format parquet)""")
c.execute(f"""copy (select l.ticker, l.ticker sym, l.d, l.open, l.high, l.low, l.close, l.volume, l.avg_vol_20d from '{L}/bars_1d.parquet' l
  join (select chain, max(d) as d_last from m group by 1 union all select chain, '{HI}' from s60) k on k.chain = l.ticker where l.d >= '{FROM}' and l.d <= k.d_last order by 1, 3) to '{F}/bars_fill.parquet' (format parquet)""")
print("missing days", c.execute("select count(*), count(distinct chain), count(distinct sym), min(d), max(d) from m").fetchone())
print("duplicate (sym, d)", c.execute("select count(*) - count(distinct (sym, d)) from m").fetchone()[0])
print("input rows", c.execute(f"select count(*), count(distinct ticker), min(d), max(d) from '{F}/bars_fill.parquet'").fetchone())
print("chains with '/' or odd ids", c.execute("select distinct chain from m where not regexp_matches(chain, '^[A-Z0-9.~]+$') limit 10").fetchall())
