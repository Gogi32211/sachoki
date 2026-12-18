"""AR_034_SIGNED_JUMP_VARIATION — features (NO outcomes).
Source: 1h store 2003-21 (regular session, 7 bins/day). Per raw symbol and full session day (exactly 7 bins spanning 6 h;
half-days skipped), INTRADAY bin log returns only (overnight excluded = not AR_001):
  r1 = ln(close_bin1 / open_bin1), r_i = ln(close_bin_i / close_bin_{i-1}) for i = 2..7
  RSP = Σ r_i² [r_i > 0]  (good realised semivariance),  RSN = Σ r_i² [r_i < 0]  (bad realised semivariance)
Over the last 21 valid session days (span ≤ 35 calendar days, no day with any |r_i| > 0.2 = bad print):
  RSJ = (Σ21 RSP − Σ21 RSN) / (Σ21 RSP + Σ21 RSN)   relative signed jump variation, scale-free in [−1, 1]
Ranked within the day's LIQUID cross-section (stitched daily close ≥ 8, close × avg_vol_20d ≥ 3 M, ≥ 200 names),
DOUBLE SORT to separate jump ASYMMETRY from the DIRECTION of the move (pre-seal: raw RSJ deciles overlapped AR_001
TUG deciles 40-43 %): ID21 = Σ21 intraday log return (Σ r_i); day quintiles of ID21, then RSJ deciles WITHIN each
ID21 quintile; ties broken by sym: H1_RSJ_TOP = top decile (upside-jump lottery stock) → veto; H2_RSJ_BOTTOM = bottom decile
(downside-jump stock, crash-risk premium) → booster.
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
select ticker as sym, cast(date as date) as d, date as ts,
       row_number() over (partition by ticker, cast(date as date) order by date) as bn,
       count(*) over (partition by ticker, cast(date as date)) as nb,
       min(date) over (partition by ticker, cast(date as date)) as t0,
       max(date) over (partition by ticker, cast(date as date)) as t1,
       case when row_number() over (partition by ticker, cast(date as date) order by date) = 1
            then ln(close / open)
            else ln(close / lag(close) over (partition by ticker, cast(date as date) order by date)) end as r
from h.bars where cast(date as date) <= '{a.until}' and open > 0 and close > 0""")
con.execute("""
create temp table dd as
select sym, d,
       sum(case when r > 0 then r * r else 0 end) as rsp,
       sum(case when r < 0 then r * r else 0 end) as rsn,
       max(abs(r)) as mx, sum(r) as idr
from bins where nb = 7 and date_diff('minute', t0, t1) = 360
group by sym, d""")
con.execute("drop table bins")
con.execute("""
create temp table f as
select sym, d,
       sum(rsp) over w as sp, sum(rsn) over w as sn, sum(idr) over w as id21, count(*) over w as n,
       sum(case when mx > 0.2 then 1 else 0 end) over w as bad,
       min(d) over w as d0
from dd
window w as (partition by sym order by d rows between 20 preceding and current row)""")
con.execute(f"""
copy (
  with x0 as (select f.sym, f.d, (f.sp - f.sn) / (f.sp + f.sn) as rsj, f.id21
             from f join (select sym, d, close, avg_vol_20d from '{STITCHED}' where d <= '{a.until}') b
               on b.sym = f.sym and b.d = f.d
             where f.n = 21 and f.bad = 0 and f.sp + f.sn > 0 and date_diff('day', f.d0, f.d) <= 35
               and b.close >= 8 and b.close * b.avg_vol_20d >= 3e6 and f.d >= '2003-11-01'),
       x as (select *, ntile(5) over (partition by d order by id21, sym) as q,
                    count(*) over (partition by d) as nd from x0),
       r as (select sym, d, nd, ntile(10) over (partition by d, q order by rsj, sym) as dec from x)
  select sym, cast(d as varchar) as d, case when dec = 10 then 'H1_RSJ_TOP' else 'H2_RSJ_BOTTOM' end as arm
  from r where nd >= 200 and dec in (1, 10)
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), count(distinct d), min(d), max(d) from '{a.out}' group by 1").fetchall())
