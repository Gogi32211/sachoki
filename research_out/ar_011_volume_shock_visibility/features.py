"""AR_011_VOLUME_SHOCK_VISIBILITY — features (no returns after day d are read).
Gervais-Kaniel-Mingelgrin (2001) high-volume return premium: an unusual volume week WITHOUT a large price move raises a
stock's visibility; with limited attention and short-sale constraints the new demand lifts the price over the next
weeks/months. Unusually LOW volume = falling visibility = discount.
Formation is weekly and non-overlapping as in the paper: events only on Fridays (weekday 5; holiday Fridays skipped).
Per ticker chain: lr_t = ln(close_t/close_{t-1}), |lr| > 0.69 NULL (seam / bad print).
  r5   = sum of clean lr over bars t-4..t (5 clean returns)
  vr5  = mean(volume, t-4..t) / mean(volume, t-54..t-5)     (reference = the prior 10 weeks; ≥ 45 positive volumes)
Liquid cross-section of day d (close ≥ 8, close × avg_vol_20d ≥ 3 M, ≥ 200 names), same-day ranks, ties by sym:
  quiet = |r5| at or below the day's median (ntile(2) = 1 by |r5|, sym)   — price-neutral condition
  H1_VOL_SHOCK_HIGH = quiet ∧ vr5 top decile    → booster (visibility premium)
  H2_VOL_SHOCK_LOW  = quiet ∧ vr5 bottom decile → veto (low-volume discount)
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4; set preserve_insertion_order=false")
con.execute(f"""
create temp table b as
select ticker, sym, d, close, volume, avg_vol_20d,
       case when abs(ln(close / lag(close) over w)) <= 0.69 then ln(close / lag(close) over w) end as lr,
       row_number() over w as nbar
from '{STITCHED}' where d <= '{a.until}' and close > 0
window w as (partition by ticker order by d)""")
con.execute("""
create temp table f as
select ticker, sym, d, nbar,
       (close >= 8 and close * avg_vol_20d >= 3e6) as liq,
       sum(lr) over w5 as r5, count(lr) over w5 as n5,
       avg(volume) over w5 as v5,
       avg(case when volume > 0 then volume end) over wb as vb, count(case when volume > 0 then 1 end) over wb as nvb
from b
window w5 as (partition by ticker order by d rows between 4 preceding and current row),
       wb as (partition by ticker order by d rows between 54 preceding and 5 preceding)""")
con.execute(f"""
copy (
  with z as (select sym, d, abs(r5) as ar5, v5 / vb as vr5 from f
             where liq and nbar >= 56 and n5 = 5 and nvb >= 45 and vb > 0 and v5 is not null
               and dayofweek(cast(d as date)) = 5),
       r as (select sym, d,
                    ntile(10) over (partition by d order by vr5, sym) as vdec,
                    ntile(2) over (partition by d order by ar5, sym) as qhalf,
                    count(*) over (partition by d) as nd from z)
  select sym, cast(d as varchar) as d,
         case when vdec = 10 then 'H1_VOL_SHOCK_HIGH' else 'H2_VOL_SHOCK_LOW' end as arm
  from r where nd >= 200 and qhalf = 1 and vdec in (1, 10)
  order by d, sym
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), min(d), max(d) from '{a.out}' group by 1").fetchall())
