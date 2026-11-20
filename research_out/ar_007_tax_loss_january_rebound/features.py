"""AR_007_TAX_LOSS_JANUARY_REBOUND — features (NO outcomes). Writes EVENTS (sym, d, arm) on the CLOSE of day d (entry = next open).
Chain = ticker (rename-stitched). Year-end close YE(ticker, Y) = close on the ticker's last bar of calendar year Y, valid only if
that bar is in the last 5 market sessions of Y (market calendar = dates with >= 500 bars) — known on the close of that bar.
Tax-year return on day d:
  December days (month(d) = 12, calendar day >= 15):   TYR = close(d) / YE(ticker, year(d) - 1) - 1  (YTD so far)
  January days (market trading days 1-3 of January):   TYR = YE(ticker, year(d) - 1) / YE(ticker, year(d) - 2) - 1 (completed year)
Seam guard: drop the chain-year if any daily |ln(1+r)| > 1.1 between the base year-end and d (backward window only).
Day-d cross-section = Book21 eligibility (close >= 8, close * avg_vol_20d >= 3 M) with TYR; >= 200 names;
deciles by TYR (order by tyr, sym). H1_TAXLOSS (+1): bottom decile (biggest tax-year losers) -> booster.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.execute(f"""
create temp table b as
select distinct ticker, sym, cast(d as date) as d, close, avg_vol_20d
from '{STITCHED}' where d <= '{a.until}' and close > 0""")
con.execute("""
create temp table r as
select ticker, sym, d, close, avg_vol_20d,
       abs(ln(close / lag(close) over (partition by ticker order by d))) as alr
from b""")
con.execute("""
create temp table r2 as
select *, sum(case when alr > 1.1 then 1 else 0 end) over (partition by ticker order by d rows between unbounded preceding and current row) as cs
from r""")
con.execute("""
create temp table cal as
select d, row_number() over (partition by year(d) order by d) as tdy,
       row_number() over (partition by year(d) order by d desc) as tdy_back
from (select d from b group by d having count(*) >= 500)""")
# year-end close: ticker's last bar of the year, must sit in the last 5 sessions of that year.
# (tdy_back is only used for a COMPLETED year Y < year(d); a year is complete once a later-year session exists)
con.execute("""
create temp table ye as
select ticker, y, close as ye_close, d as ye_d from (
  select r.ticker, year(r.d) as y, r.close, r.d,
         row_number() over (partition by r.ticker, year(r.d) order by r.d desc) as rk
  from r) where rk = 1""")
con.execute("""
create temp table ye_ok as
select ye.* from ye join cal on cal.d = ye.ye_d
where cal.tdy_back <= 5
  and exists (select 1 from cal c2 where year(c2.d) = ye.y + 1)""")
# December days: YTD vs prior year-end; seam guard over (prior ye_d, d]
con.execute("""
create temp table xd as
select r.sym, r.d, r.close / y1.ye_close - 1 as tyr, r.ticker, y1.ye_d as base_d
from r join cal on cal.d = r.d
join ye_ok y1 on y1.ticker = r.ticker and y1.y = year(r.d) - 1
where month(r.d) = 12 and day(r.d) >= 15
  and r.d >= '2004-01-01' and r.close >= 8 and r.close * r.avg_vol_20d >= 3e6""")
# January days: completed prior-year return
con.execute("""
create temp table xj as
select r.sym, r.d, y1.ye_close / y2.ye_close - 1 as tyr, r.ticker, y2.ye_d as base_d
from r join cal on cal.d = r.d
join ye_ok y1 on y1.ticker = r.ticker and y1.y = year(r.d) - 1
join ye_ok y2 on y2.ticker = r.ticker and y2.y = year(r.d) - 2
where month(r.d) = 1 and cal.tdy <= 3
  and r.d >= '2004-01-01' and r.close >= 8 and r.close * r.avg_vol_20d >= 3e6""")
con.execute("""
create temp table x as
select x.sym, x.d, x.tyr from (select * from xd union all select * from xj) x
join r2 a on a.ticker = x.ticker and a.d = x.d
join r2 c on c.ticker = x.ticker and c.d = x.base_d
where a.cs - c.cs = 0""")
con.execute("""
create temp table y as
select *, ntile(10) over (partition by d order by tyr, sym) as dec, count(*) over (partition by d) as n from x""")
con.execute(f"""
copy (
  select distinct sym, cast(cast(d as date) as varchar) as d, 'H1_TAXLOSS' as arm
  from y where n >= 200 and dec = 1
  order by 2, 1
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
