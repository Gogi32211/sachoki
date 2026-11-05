"""AR_002_MAX_LOTTERY — features (no returns after day d are read).
Per ticker chain, on the close of day d: r = close_t / close_{t-1} − 1 and MAX21 = the largest r of the last 21 bars
(day d included). Needs 22 consecutive bars of the same chain; a window holding any |ln(1+r)| > 0.69 (split seam /
bad print, ≈ +100 % / −50 %) is skipped. Ranked within the day's LIQUID cross-section (close ≥ 8, close × avg_vol_20d
≥ 3 M — the Book21 eligibility, ≥ 200 names): H1_MAX_TOP = top decile of MAX21 (lottery-like stock) → veto.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.execute(f"""
create temp table b as
select ticker, sym, d, close, avg_vol_20d, close / lag(close) over w - 1 as r
from '{STITCHED}' where d <= '{a.until}' and close > 0
window w as (partition by ticker order by d)""")
con.execute("""
create temp table f as
select sym, d, close, avg_vol_20d,
       max(r) over w21 as max21, count(r) over w21 as n21,
       sum(case when abs(ln(1 + r)) > 0.69 then 1 else 0 end) over w21 as bad21
from b where r > -1 window w21 as (partition by ticker order by d rows between 20 preceding and current row)""")
con.execute(f"""
copy (
  with x as (select sym, d, max21 from f
             where n21 = 21 and bad21 = 0 and close >= 8 and close * avg_vol_20d >= 3e6 and d >= '2003-11-01'),
       r as (select sym, d, ntile(10) over (partition by d order by max21, sym) as dec, count(*) over (partition by d) as nd from x)
  select sym, cast(d as varchar) as d, 'H1_MAX_TOP' as arm from r where nd >= 200 and dec = 10
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*) from '{a.out}' group by 1").fetchall())
