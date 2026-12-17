"""AR_033_NO_NEWS_REVERSAL — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Idea I055 (Chan 2003 'news vs no-news'): a large drop WITHOUT a public filing is a liquidity / noise shock that liquidity
providers are paid to reverse; the same drop WITH a filing is hard news that is under-reacted (continuation).
Bars: stitched 1D (ticker = chain id, sym = raw symbol of the day). r5 = close_d / close of the chain's 5th bar back − 1
(the 5th bar back must be ≤ 10 calendar days earlier). Cross-section on d = Book21-eligible bars (close ≥ 8 and
close × avg_vol_20d ≥ 3 M) with r5 defined; bottom decile = row_number over (order by r5, sym) ≤ ceil(n / 10)
(deterministic ties). Entry trigger = in the bottom decile on d AND not in it on the chain's previous bar (fresh entry).
News: SEC submissions.zip, filings LISTED UNDER the company's own CIK with an issuer-only form (8-K, 8-K/A, 10-Q, 10-Q/A,
10-K, 10-K/A, 10-K405, 10-KSB, 10-QSB, 10-KT, 6-K, 20-F, 40-F). CIK via data/cik_map.parquet (static copy of the
delist_v1 ticker → CIK map, as AR_013/032). news = at least one such filing with filingDate in [d − 7 calendar days, d]
(a filing dated d is public before the next-open entry). Chains without a CIK file are dropped from both arms.
H1_NONEWS (+1): fresh bottom-decile entry with NO filing in the window → reversal booster.
H2_NEWS   (−1): fresh bottom-decile entry WITH a filing in the window → continuation veto.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet")
FORMS = {"8-K", "8-K/A", "10-Q", "10-Q/A", "10-K", "10-K/A", "10-K405", "10-KSB", "10-QSB", "10-KT", "6-K", "20-F", "40-F"}
m = pd.read_parquet(MAP)
z = zipfile.ZipFile(SUB); names = set(z.namelist())
rows, have = [], []
def add(cik, blk):
    for f, fd in zip(blk["form"], blk["filingDate"]):
        if f in FORMS and fd <= a.until:
            rows.append((cik, fd))
for cik in sorted(set(m.cik)):
    n = f"CIK{cik}.json"
    if n not in names: continue
    have.append(cik)
    d = json.loads(z.read(n)); add(cik, d["filings"]["recent"])
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: add(cik, json.loads(z.read(fl["name"])))
F = pd.DataFrame(rows, columns=["cik", "fd"]).drop_duplicates()
F["fd"] = pd.to_datetime(F["fd"]).dt.date
M = m[m.cik.isin(set(have))][["ticker", "cik"]].drop_duplicates("ticker")
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("F", F); con.register("M", M)
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and cast(d as date) >= date '2003-06-01' and close > 0""")
con.execute("""
create temp table r as
select ticker, sym, d, close, dv,
  lag(close, 5) over w as c5, lag(d, 5) over w as d5,
  row_number() over w as rn
from b window w as (partition by ticker order by d)""")
con.execute("""
create temp table x as
select ticker, sym, d, r5, rn,
  row_number() over (partition by d order by r5, sym) as k,
  count(*) over (partition by d) as n
from (select ticker, sym, d, rn, close / c5 - 1 as r5 from r
      where close >= 8 and dv >= 3e6 and c5 > 0 and d - d5 <= 10)""")
con.execute("create temp table bot as select ticker, sym, d, rn from x where k <= ceil(n / 10.0)")
con.execute("""
create temp table fresh as
select bot.ticker, bot.sym, bot.d from bot
left join bot p on p.ticker = bot.ticker and p.rn = bot.rn - 1
where p.ticker is null""")
con.execute("""
create temp table ev as
select fresh.sym, fresh.d,
  exists (select 1 from F where F.cik = M.cik and F.fd between fresh.d - interval 7 days and fresh.d) as news
from fresh join M on M.ticker = fresh.ticker""")
con.execute(f"""
copy (
  select distinct sym, cast(d as varchar) as d, case when news then 'H2_NEWS' else 'H1_NONEWS' end as arm
  from ev where d >= date '2004-01-01' order by 2, 1, 3
) to '{a.out}' (format parquet)""")
print("filings", len(F), "ciks", len(have))
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, arm, count(*) from '{a.out}' group by 1, 2 order by 1, 2").fetchall())
