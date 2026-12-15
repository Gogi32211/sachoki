"""AR_031_LAST_HOUR_INSTITUTIONAL_FLOW — features (NO outcomes).
Source: 1h store 2003-21 (regular session, 7 bins/day, the 7th = 15:30-16:00 ET = the LAST 30 MINUTES).
Per raw symbol and session day (full days only: exactly 7 bins spanning 6 h; half-days skipped):
  LH  = ln(close_bin7 / close_bin6)   = last-30-minute return (closing flow window)
  per symbol, over the last 21 valid session days (span ≤ 35 calendar days, no |LH| > 0.2):
  LHT = Σ21 LH / sqrt(Σ21 LH²)          = scale-free persistence of the closing drift (t-like, in [−√21, √21])
Ranked within the day's LIQUID cross-section (stitched daily close ≥ 8, close × avg_vol_20d ≥ 3 M, ≥ 200 names),
ties broken by sym: H1_LH_BOTTOM = bottom decile (persistent last-30-min selling = institutional distribution) → veto;
H2_LH_TOP = top decile (persistent closing buying = accumulation) → booster.
Within-day ratios only → no corp-action basis issue. Backward windows only.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
H1 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/hist_1h.duckdb"
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.execute(f"attach '{H1}' as h (READ_ONLY)")
con.execute(f"""
create temp table bins as
select ticker as sym, cast(date as date) as d, date as ts, open, close,
       row_number() over (partition by ticker, cast(date as date) order by date) as bn,
       count(*) over (partition by ticker, cast(date as date)) as nb,
       min(date) over (partition by ticker, cast(date as date)) as t0,
       max(date) over (partition by ticker, cast(date as date)) as t1
from h.bars where cast(date as date) <= '{a.until}' and open > 0 and close > 0""")
con.execute("""
create temp table dd as
select sym, d,
       ln(max(case when bn = 7 then close end) / max(case when bn = 6 then close end)) as lh
from bins where nb = 7 and date_diff('minute', t0, t1) = 360
group by sym, d""")
con.execute("drop table bins")
con.execute("""
create temp table f as
select sym, d,
       sum(lh) over w as s, sum(lh * lh) over w as s2, count(lh) over w as n,
       sum(case when abs(lh) > 0.2 then 1 else 0 end) over w as bad,
       min(d) over w as d0
from dd where lh is not null
window w as (partition by sym order by d rows between 20 preceding and current row)""")
con.execute(f"""
copy (
  with x as (select f.sym, f.d, f.s / sqrt(f.s2) as lht
             from f join (select sym, d, close, avg_vol_20d from '{STITCHED}' where d <= '{a.until}') b
               on b.sym = f.sym and b.d = f.d
             where f.n = 21 and f.bad = 0 and f.s2 > 0 and date_diff('day', f.d0, f.d) <= 35
               and b.close >= 8 and b.close * b.avg_vol_20d >= 3e6 and f.d >= '2003-11-01'),
       r as (select sym, d, ntile(10) over (partition by d order by lht, sym) as dec,
                    count(*) over (partition by d) as nd from x)
  select sym, cast(d as varchar) as d, case when dec = 1 then 'H1_LH_BOTTOM' else 'H2_LH_TOP' end as arm
  from r where nd >= 200 and dec in (1, 10)
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), count(distinct d), min(d), max(d) from '{a.out}' group by 1").fetchall())
