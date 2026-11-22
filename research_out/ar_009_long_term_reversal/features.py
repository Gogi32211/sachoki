"""AR_009_LONG_TERM_REVERSAL — features (no returns after day d are read).
Per ticker chain lr_t = ln(close_t / close_{t-1}); |lr| > 0.69 (split seam / bad print) set to NULL.
LTR = sum of clean lr over bars t-503 .. t-252 of the chain (= the 12 months that END one year ago: months 13-24 of the
De Bondt-Thaler / Fama-French long-term-reversal formation, skipping the last 12 months so the 12-month momentum window
is excluded), required ≥ 230 clean returns in that 252-bar block and ≥ 504 prior bars in the chain.
Daily deciles of LTR within the LIQUID cross-section of day d (close ≥ 8, close × avg_vol_20d ≥ 3 M, ≥ 200 names, ties by sym):
H1_LTR_LOSER = decile 1 → booster, H2_LTR_WINNER = decile 10 → veto.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4; set preserve_insertion_order=false")
con.execute(f"""
create temp table b as
select ticker, sym, d, close, avg_vol_20d, ln(close / lag(close) over w) as lr0,
       row_number() over w as nbar
from '{STITCHED}' where d <= '{a.until}' and close > 0
window w as (partition by ticker order by d)""")
con.execute("""
create temp table f as
select ticker, sym, d, nbar,
       (close >= 8 and close * avg_vol_20d >= 3e6) as liq,
       sum(case when abs(lr0) <= 0.69 then lr0 end) over w as ltr,
       count(case when abs(lr0) <= 0.69 then lr0 end) over w as nltr
from b
window w as (partition by ticker order by d rows between 503 preceding and 252 preceding)""")
con.execute(f"""
copy (
  with z as (select sym, d, ltr from f
             where liq and nbar >= 505 and nltr >= 230 and ltr is not null),
       r as (select sym, d, ntile(10) over (partition by d order by ltr, sym) as dec, count(*) over (partition by d) as nd from z)
  select sym, cast(d as varchar) as d, case when dec = 1 then 'H1_LTR_LOSER' else 'H2_LTR_WINNER' end as arm
  from r where nd >= 200 and dec in (1, 10)
) to '{a.out}' (format parquet)""")
print("events", con.execute(f"select arm, count(*), min(d), max(d) from '{a.out}' group by 1").fetchall())
