"""AR_010_VOLUME_RETURN_DYNAMICS — features (no returns after day d are read).
Llorente-Michaely-Saar-Wang (2002): high volume with a price fall is hedging/liquidity trading (reverses) in names with
LOW information asymmetry, but informed selling (continues) in names with HIGH asymmetry.
Per ticker chain: lr_t = ln(close_t/close_{t-1}), |lr| > 0.69 NULL (seam / bad print).
  r5     = sum of clean lr over bars t-4..t (≥ 5 clean returns)
  abvol5 = mean(volume, t-4..t) / mean(volume, t-64..t-5)   (≥ 55 prior volumes > 0)
  dv60   = median(close × volume, t-59..t)                 (asymmetry proxy: smaller $-volume = more asymmetric)
Liquid cross-section of day d (close ≥ 8, close × avg_vol_20d ≥ 3 M, ≥ 200 names), same-day ranks, ties by sym:
  loser   = r5 bottom decile;  highvol = abvol5 top tercile;  asym tercile by dv60 (1 = smallest $-volume).
  H1_ASYM_VOL_LOSER   = loser ∧ highvol ∧ dv60 tercile 1 → veto (informed selling continues)
  H2_LIQUID_VOL_LOSER = loser ∧ highvol ∧ dv60 tercile 3 → booster (liquidity-driven selling reverses)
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
       avg(case when volume > 0 then volume end) over wb as vb, count(case when volume > 0 then 1 end) over wb as nvb,
       median(close * volume) over w60 as dv60
from b
window w5 as (partition by ticker order by d rows between 4 preceding and current row),
       wb as (partition by ticker order by d rows between 64 preceding and 5 preceding),
       w60 as (partition by ticker order by d rows between 59 preceding and current row)""")
con.execute(f"""
copy (
  with z as (select sym, d, r5, v5 / vb as abvol5, dv60 from f
             where liq and nbar >= 66 and n5 = 5 and nvb >= 55 and vb > 0 and dv60 > 0 and r5 is not null),
       r as (select sym, d,
                    ntile(10) over (partition by d order by r5, sym) as rdec,
                    ntile(3) over (partition by d order by abvol5, sym) as vter,
                    ntile(3) over (partition by d order by dv60, sym) as ater,
                    count(*) over (partition by d) as nd from z)
  select sym, cast(d as varchar) as d,
         case when ater = 1 then 'H1_ASYM_VOL_LOSER' else 'H2_LIQUID_VOL_LOSER' end as arm
  from r where nd >= 200 and rdec = 1 and vter = 3 and ater in (1, 3)
  order by d, sym
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), min(d), max(d) from '{a.out}' group by 1").fetchall())
