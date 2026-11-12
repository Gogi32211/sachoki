"""AR_004_RETURN_SEASONALITY — features (NO outcomes). Writes EVENTS (sym, d, arm) on the CLOSE of day d (entry = next open).
Monthly chain return mr(ticker, Y, M) = exp(Σ ln(1+r_daily)) over the bars of calendar month M of year Y (the first daily r
uses the previous month's last close), valid only with ≥ 15 daily returns and no seam |ln(1+r)| > 0.69 in that month.
SEAS(ticker, Y, M) = mean of mr(ticker, Y−j, M) for j = 1..5 (same calendar month, earlier years only), ≥ 2 valid years.
Event days = the first 5 trading days of each calendar month (trading-day index from a market calendar = dates with ≥ 500
bars, counted from the month start, so it is causal). Day-d cross-section = Book21 eligibility (close ≥ 8, close ×
avg_vol_20d ≥ 3 M) with a SEAS value for (year(d), month(d)); ≥ 200 names; deciles by SEAS (order by seas, sym).
H1_SEAS_HI (+1): top decile → booster.   H2_SEAS_LO (−1): bottom decile → veto.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.execute(f"""
create temp table b as
select distinct ticker, sym, cast(d as date) as d, close, avg_vol_20d
from '{STITCHED}' where d <= '{a.until}' and close > 0""")
con.execute("""
create temp table r as
select ticker, sym, d, close, avg_vol_20d, close / lag(close) over (partition by ticker order by d) - 1 as r from b""")
con.execute("""
create temp table mr as
select ticker, year(d) as y, month(d) as m, exp(sum(ln(1 + r))) - 1 as mret
from r where r > -1
group by 1, 2, 3
having count(*) >= 15 and max(abs(ln(1 + r))) <= 0.69""")
con.execute("""
create temp table seas as
select c.ticker, c.y, c.m, avg(p.mret) as seas, count(*) as ny
from (select distinct ticker, y + j as y, m from mr, range(1, 6) t(j)) c
join mr p on p.ticker = c.ticker and p.m = c.m and p.y between c.y - 5 and c.y - 1
group by 1, 2, 3 having count(*) >= 2""")
con.execute("""
create temp table cal as
select d, row_number() over (partition by year(d), month(d) order by d) as tdm
from (select d from b group by d having count(*) >= 500)""")
con.execute("""
create temp table x as
select r.sym, r.d, s.seas
from r join cal on cal.d = r.d
join seas s on s.ticker = r.ticker and s.y = year(r.d) and s.m = month(r.d)
where cal.tdm <= 5 and r.d >= '2004-01-01' and r.close >= 8 and r.close * r.avg_vol_20d >= 3e6""")
con.execute("""
create temp table y as
select *, ntile(10) over (partition by d order by seas, sym) as dec, count(*) over (partition by d) as n from x""")
con.execute(f"""
copy (
  select distinct sym, cast(d as varchar) as d, case when dec = 10 then 'H1_SEAS_HI' else 'H2_SEAS_LO' end as arm
  from y where n >= 200 and dec in (1, 10)
  order by 2, 1
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
