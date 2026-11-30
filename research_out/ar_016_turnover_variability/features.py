"""AR_016_TURNOVER_VARIABILITY — features (no returns after day d are read).
Chordia-Subrahmanyam-Anshuman (2001): the VARIABILITY of trading activity (coefficient of variation of monthly dollar
volume) is negatively priced in the cross-section, after controlling for the level of trading activity.
Formation is monthly and non-overlapping: events only on the first trading day of each calendar month (market calendar =
distinct bar dates; a day whose month differs from the previous market day's month).
Per ticker chain:
  dv     = close * volume
  dv21_t = sum(dv, t-20..t)                 (21 bars with positive volume required)
  the 12 non-overlapping 21-bar blocks ending at t, t-21, ..., t-231 (252 bars back)
  cv12   = stddev_samp(12 blocks) / mean(12 blocks)
Liquid cross-section of day d (close ≥ 8, close × avg_vol_20d ≥ 3 M, ≥ 200 names), same-day ranks, ties by sym:
  lq     = quintile of the 252-bar mean dollar volume (level control, as in the paper)
  cdec   = decile of cv12 INSIDE the day's lq quintile
  H1_CV_HIGH = cdec 10 → veto    (erratic trading activity → lower returns)
  H2_CV_LOW  = cdec 1  → booster (steady trading activity → higher returns)
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4; set preserve_insertion_order=false")
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, avg_vol_20d,
       sum(close * volume) over w21 as dv21,
       count(case when volume > 0 then 1 end) over w21 as n21,
       row_number() over w as nbar
from '{STITCHED}' where d <= '{a.until}' and close > 0
window w as (partition by ticker order by d),
       w21 as (partition by ticker order by d rows between 20 preceding and current row)""")
con.execute("""
create temp table cal as
select d, (month(d) <> month(lag(d) over (order by d))) as first_of_month
from (select distinct d from b)""")
lags = ", ".join(f"lag(dv21, {21 * k}) over w as b{k}, lag(n21, {21 * k}) over w as n{k}" for k in range(12))
blocks = ", ".join(f"b{k}" for k in range(12))
nok = " and ".join(f"n{k} = 21" for k in range(12))
con.execute(f"""
create temp table f as
with l as (select ticker, sym, d, nbar, close, avg_vol_20d, {lags}
           from b window w as (partition by ticker order by d))
select sym, d,
       list_stddev_samp([{blocks}]) / list_avg([{blocks}]) as cv12,
       list_avg([{blocks}]) as lvl
from l join cal using (d)
where cal.first_of_month and nbar >= 252 and {nok}
  and close >= 8 and close * avg_vol_20d >= 3e6""")
con.execute(f"""
copy (
  with q as (select sym, d, cv12, ntile(5) over (partition by d order by lvl, sym) as lq,
                    count(*) over (partition by d) as nd
             from f where cv12 is not null and lvl > 0),
       r as (select sym, d, nd, ntile(10) over (partition by d, lq order by cv12, sym) as cdec from q)
  select sym, cast(d as varchar) as d,
         case when cdec = 10 then 'H1_CV_HIGH' else 'H2_CV_LOW' end as arm
  from r where nd >= 200 and cdec in (1, 10)
  order by d, sym
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), min(d), max(d) from '{a.out}' group by 1").fetchall())
