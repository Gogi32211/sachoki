"""AR_005_BETTING_AGAINST_BETA — features (no returns after day d are read).
Per ticker chain r_t = close_t / close_{t-1} − 1; returns with |ln(1+r)| > 0.69 (split seam / bad print) set to NULL.
Market m_t = same-day equal-weight mean of r_t over the LIQUID cross-section (close ≥ 8, close × avg_vol_20d ≥ 3 M,
valid r; ≥ 200 names that day, else no market that day). BETA252 on the close of d = regr_slope(r, m) over the last
252 bars of the chain (d included), needs ≥ 200 valid (r, m) pairs. Ranked within the day's liquid cross-section
(≥ 200 names, ties by sym): H1_BETA_TOP = top decile (veto), H2_BETA_BOTTOM = bottom decile (booster).
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4; set preserve_insertion_order=false")
con.execute(f"""
create temp table b as
select ticker, sym, d, close, avg_vol_20d, close / lag(close) over w - 1 as r0
from '{STITCHED}' where d <= '{a.until}' and close > 0
window w as (partition by ticker order by d)""")
con.execute("""
create temp table b2 as
select ticker, sym, d, close, avg_vol_20d,
       case when r0 > -1 and abs(ln(1 + r0)) <= 0.69 then r0 end as r,
       (close >= 8 and close * avg_vol_20d >= 3e6) as liq
from b""")
con.execute("""
create temp table mkt as
select d, avg(r) as m, count(*) as nm from b2 where liq and r is not null group by d having count(*) >= 200""")
con.execute("""
create temp table f as
select x.ticker, x.sym, x.d, x.liq,
       regr_slope(x.r, k.m) over w as beta, regr_count(x.r, k.m) over w as nb
from b2 x left join mkt k using (d)
window w as (partition by x.ticker order by x.d rows between 251 preceding and current row)""")
con.execute(f"""
copy (
  with z as (select sym, d, beta from f where liq and nb >= 200 and beta is not null and d >= '2003-11-01'),
       r as (select sym, d, ntile(10) over (partition by d order by beta, sym) as dec, count(*) over (partition by d) as nd from z)
  select sym, cast(d as varchar) as d, case when dec = 10 then 'H1_BETA_TOP' else 'H2_BETA_BOTTOM' end as arm
  from r where nd >= 200 and dec in (1, 10)
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), min(d), max(d) from '{a.out}' group by 1").fetchall())
