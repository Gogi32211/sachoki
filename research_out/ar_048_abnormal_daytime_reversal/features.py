"""AR_048_ABNORMAL_DAYTIME_REVERSAL — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Idea I076 (Akbas, Boehmer, Jiang & Koch 2022: daytime arbitrageurs over-correct overnight price pressure).
Negative daytime reversal day: open > previous close AND close < open (overnight up, daytime down).
NR21(d)  = number of such days in the last 21 sessions / 21 (d included).
BASE(d)  = the same share over the 252 sessions BEFORE those 21 (no overlap).
AB_NR(d) = NR21 / BASE. The own-history ratio removes the persistent clientele split that AR_001 ranked.
Needs 273 consecutive bar pairs of the chain (274 bars); BASE > 0; a pair with |ln overnight| or |ln daytime| > 0.5 (split seam / bad print)
is not counted as a reversal.
Every day, among Book21-eligible chains (close >= 8, close x avg_vol_20d >= 3 M), AB_NR deciles (ties by sym, ticker).
H1_AB_NR_HIGH (+1): top decile. State arm, every eligible day; dates end 2021-12-31. All inputs dated <= d.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2021-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
con = duckdb.connect(); con.execute("set memory_limit='5GB'; set threads=4")
con.execute(f"""create temp table b as
select ticker, sym, cast(d as date) d, coalesce(close >= 8 and close * avg_vol_20d >= 3e6, false) ok,
       ln(open / lag(close) over w) onr, ln(close / open) idr
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and open > 0 and close > 0
window w as (partition by ticker order by d)""")
con.execute("""create temp table f as
select ticker, sym, d, ok, sum(nr) over w21 n21, sum(nr) over w252 n252, count(nr) over w21 c21, count(nr) over w252 c252
from (select ticker, sym, d, ok, case when onr is null then null when onr > 0 and idr < 0 and onr <= 0.5 and idr >= -0.5 then 1 else 0 end nr from b)
window w21 as (partition by ticker order by d rows between 20 preceding and current row),
       w252 as (partition by ticker order by d rows between 272 preceding and 21 preceding)""")
con.execute("""create temp table g as select sym, ticker, d, n21, n252, (n21 / 21.0) / (n252 / 252.0) ab,
  ntile(10) over (partition by d order by (n21 * 12.0) / n252, sym, ticker) dcl, count(*) over (partition by d) nd
from f where ok and c21 = 21 and c252 = 252 and n252 > 0""")
con.execute(f"""copy (select distinct sym, cast(d as varchar) d, 'H1_AB_NR_HIGH' arm from g where dcl = 10 and nd >= 200 order by 2, 1)
  to '{a.out}' (format parquet)""")
print("events", con.execute(f"select count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}'").fetchall())
print("AB_NR, NR21, BASE arm / rest", con.execute("select dcl = 10, round(avg(ab),3), round(avg(n21/21.0),3), round(avg(n252/252.0),3) from g group by 1 order by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, count(*) from '{a.out}' group by 1 order by 1").fetchall())
