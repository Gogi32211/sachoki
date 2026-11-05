"""AR_001_OVERNIGHT_INTRADAY_TUG — features (no returns after day d are read).
Per ticker chain, on the close of day d: ON20 = sum of the last 20 overnight log returns ln(open_t / close_{t-1}),
ID20 = sum of the last 20 intraday log returns ln(close_t / open_t); TUG = ON20 − ID20. Needs 21 consecutive bars of
the same chain; a window holding any |overnight| > 0.5 or |intraday| > 0.5 (split seam / bad print) is skipped.
Ranked within the day's LIQUID cross-section (close ≥ 8, close × avg_vol_20d ≥ 3 M — the Book21 eligibility):
H1_TUG_TOP = top decile (overnight-up / intraday-down = distribution) → veto;
H2_TUG_BOTTOM = bottom decile (intraday-up / overnight-down = accumulation) → booster.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.execute(f"""
create temp table b as
select ticker, sym, d, close, avg_vol_20d,
       ln(open / lag(close) over w) as onr, ln(close / open) as idr
from '{STITCHED}' where d <= '{a.until}' and open > 0 and close > 0
window w as (partition by ticker order by d)""")
con.execute("""
create temp table f as
select ticker, sym, d, close, avg_vol_20d,
       sum(onr) over w20 as on20, sum(idr) over w20 as id20, count(onr) over w20 as n20,
       sum(case when abs(onr) > 0.5 or abs(idr) > 0.5 then 1 else 0 end) over w20 as bad20
from b window w20 as (partition by ticker order by d rows between 19 preceding and current row)""")
con.execute(f"""
copy (
  with x as (select sym, d, on20 - id20 as tug from f
             where n20 = 20 and bad20 = 0 and close >= 8 and close * avg_vol_20d >= 3e6 and d >= '2003-11-01'),
       r as (select sym, d, tug, ntile(10) over (partition by d order by tug) as dec, count(*) over (partition by d) as nd from x)
  select sym, cast(d as varchar) as d, case when dec = 10 then 'H1_TUG_TOP' else 'H2_TUG_BOTTOM' end as arm
  from r where nd >= 200 and dec in (1, 10)
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*) from '{a.out}' group by 1").fetchall())
