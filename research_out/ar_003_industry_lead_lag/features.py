"""AR_003_INDUSTRY_LEAD_LAG — features (no returns after day d are read).
Industry = 2-digit SIC of the chain's CIK (data/sic_map.parquet: ref_tickers ticker → CIK → current SEC SIC; static,
NOT point-in-time — SIC codes rarely change; SIC 67xx trusts / funds / SPACs and 99xx excluded).
Per ticker chain on the close of d: r21 = close_d / close_{d−21} − 1 (22 consecutive bars of the chain, no seam with
|ln(1+r)| > 0.69 in the window). Day d LIQUID cross-section = Book21 eligibility (close ≥ 8, close × avg_vol_20d ≥ 3 M).
Within each (d, industry) with ≥ 10 liquid members: rank by dollar volume dv = close × avg_vol_20d (desc, sym);
LEADERS = top 30 % (ntile(10) ≤ 3), FOLLOWERS = bottom 50 % (ntile(10) ≥ 6). L21 = equal mean r21 of the leaders.
Industries (≥ 20 qualifying that day) ranked by L21 into quintiles (order by L21, sic2).
H1_LAG_UP   (+1): follower, industry in the top L21 quintile, own r21 < L21 (has not followed the leaders up) → booster.
H2_LAG_DOWN (−1): follower, industry in the bottom L21 quintile, own r21 > L21 (has not followed them down) → veto.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "sic_map.parquet")
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.execute(f"""
create temp table b as
select ticker, sym, d, close, avg_vol_20d, close / lag(close) over w - 1 as r
from '{STITCHED}' where d <= '{a.until}' and close > 0
window w as (partition by ticker order by d)""")
con.execute("""
create temp table f as
select ticker, sym, d, close, avg_vol_20d,
       exp(sum(ln(1 + r)) over w20) - 1 as r21, count(r) over w20 as n21,
       sum(case when abs(ln(1 + r)) > 0.69 then 1 else 0 end) over w20 as bad21
from b where r > -1 window w20 as (partition by ticker order by d rows between 20 preceding and current row)""")
con.execute(f"""
create temp table x as
select f.sym, f.d, f.r21, f.close * f.avg_vol_20d as dv, m.sic2
from f join '{MAP}' m on m.ticker = f.ticker
where f.n21 = 21 and f.bad21 = 0 and f.close >= 8 and f.close * f.avg_vol_20d >= 3e6 and f.d >= '2003-11-01'
  and m.sic2 not in (67, 99)""")
con.execute("""
create temp table y as
select *, ntile(10) over (partition by d, sic2 order by dv desc, sym) as dvd, count(*) over (partition by d, sic2) as ni
from x""")
con.execute("""
create temp table ind as
select d, sic2, avg(r21) as l21 from y where ni >= 10 and dvd <= 3 group by 1, 2""")
con.execute("""
create temp table iq as
select d, sic2, l21, ntile(5) over (partition by d order by l21, sic2) as q, count(*) over (partition by d) as nind from ind""")
con.execute(f"""
copy (
  select y.sym, cast(y.d as varchar) as d,
         case when iq.q = 5 then 'H1_LAG_UP' else 'H2_LAG_DOWN' end as arm
  from y join iq on iq.d = y.d and iq.sic2 = y.sic2
  where iq.nind >= 20 and y.ni >= 10 and y.dvd >= 6
    and ((iq.q = 5 and y.r21 < iq.l21) or (iq.q = 1 and y.r21 > iq.l21))
  order by 2, 1
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym) from '{a.out}' group by 1").fetchall())
