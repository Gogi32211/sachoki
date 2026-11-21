"""AR_008_DOWNSIDE_BETA — features (no returns after day d are read).
Per ticker chain r_t = close_t / close_{t-1} − 1; |ln(1+r)| > 0.69 (split seam / bad print) set to NULL.
Market m_t = same-day equal-weight mean r over the LIQUID cross-section (close ≥ 8, close × avg_vol_20d ≥ 3 M, ≥ 200 names).
Over the last 252 bars of the chain (d included): BETA_DN = regr_slope(r, m) on days with m < 0 (≥ 80 pairs),
BETA_UP = regr_slope(r, m) on days with m ≥ 0 (≥ 80 pairs). ASYM = BETA_DN − BETA_UP (Ang-Chen-Xing relative downside risk,
defined on the asymmetry, not the beta level). Daily deciles within the liquid cross-section (≥ 200 names, ties by sym):
H1_DNBETA_TOP = decile 10 → booster, H2_DNBETA_BOTTOM = decile 1 → veto.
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
select ticker, sym, d,
       case when r0 > -1 and abs(ln(1 + r0)) <= 0.69 then r0 end as r,
       (close >= 8 and close * avg_vol_20d >= 3e6) as liq
from b""")
con.execute("""
create temp table mkt as
select d, avg(r) as m from b2 where liq and r is not null group by d having count(*) >= 200""")
con.execute("""
create temp table f as
select x.ticker, x.sym, x.d, x.liq,
       regr_slope(case when k.m < 0 then x.r end, case when k.m < 0 then k.m end) over w as bdn,
       regr_count(case when k.m < 0 then x.r end, case when k.m < 0 then k.m end) over w as ndn,
       regr_slope(case when k.m >= 0 then x.r end, case when k.m >= 0 then k.m end) over w as bup,
       regr_count(case when k.m >= 0 then x.r end, case when k.m >= 0 then k.m end) over w as nup
from b2 x left join mkt k using (d)
window w as (partition by x.ticker order by x.d rows between 251 preceding and current row)""")
con.execute(f"""
copy (
  with z as (select sym, d, bdn - bup as asym from f
             where liq and ndn >= 80 and nup >= 80 and bdn is not null and bup is not null and d >= '2003-11-01'),
       r as (select sym, d, ntile(10) over (partition by d order by asym, sym) as dec, count(*) over (partition by d) as nd from z)
  select sym, cast(d as varchar) as d, case when dec = 10 then 'H1_DNBETA_TOP' else 'H2_DNBETA_BOTTOM' end as arm
  from r where nd >= 200 and dec in (1, 10)
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), min(d), max(d) from '{a.out}' group by 1").fetchall())
