"""AR_013_ACTIVIST_13D_DRIFT — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip (every filing listed under a CIK, incl. Schedules 13D filed ABOUT it as subject company).
Map: data/cik_map.parquet = delist_v1 ref_tickers (ticker = stitched chain id → CIK, incl. delisted), static copy.
Filing set per CIK: form 'SC 13D' or 'SCHEDULE 13D' (initial only, no /A); drop accessions whose filer-agent prefix equals
the CIK itself (the company filing as an investor). Qualifying filing = no other initial 13D on the CIK in the prior 365
calendar days AND < 4 initial 13Ds in the prior 1095 days (frequent listers = the CIK is an investor, not a subject).
Event day d = the chain's first bar with d > filingDate (strictly after: no trust in acceptance time), and d ≤ filingDate
+ 7 calendar days. Must be Book21-eligible on d: close ≥ 8 and close × avg_vol_20d ≥ 3 M.
H1_13D     (+1): every qualifying event → booster.
H2_13D_LOW (+1): subset of H1 whose dollar volume dv = close × avg_vol_20d ranks in the bottom half of day d's eligible
                 cross-section (order by dv, sym) = low-salience names where the mechanism says under-reaction is larger.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet")
m = pd.read_parquet(MAP)
ciks = sorted(set(m.cik))
z = zipfile.ZipFile(SUB); names = set(z.namelist())
rows = []
def add(cik, blk):
    for f, fd, acc in zip(blk["form"], blk["filingDate"], blk["accessionNumber"]):
        if f in ("SC 13D", "SCHEDULE 13D") and fd <= a.until and acc[:10] != cik:
            rows.append((cik, fd, acc))
for cik in ciks:
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n)); add(cik, d["filings"]["recent"])
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: add(cik, json.loads(z.read(fl["name"])))
F = pd.DataFrame(rows, columns=["cik", "fd", "acc"]).drop_duplicates("acc")
F["fd"] = pd.to_datetime(F["fd"])
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("F", F); con.register("M", m)
con.execute("""
create temp table q as
select cik, fd from (
  select cik, fd,
    count(*) over (partition by cik order by fd range between interval 365 days preceding and current row) - 1 as n365,
    count(*) over (partition by cik order by fd range between interval 1095 days preceding and current row) - 1 as n1095,
    count(*) over (partition by cik, fd) as nsame
  from (select cik, fd from F)
) where n365 = nsame - 1 and n1095 - (nsame - 1) < 4
group by cik, fd""")
# (n365 counts same-day duplicates too: same-day multi-filer groups are one event, allowed)
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and cast(d as date) >= date '2003-09-01' and close > 0""")
con.execute("""
create temp table el as
select ticker, sym, d, dv, row_number() over (partition by d order by dv, sym) as rk, count(*) over (partition by d) as nd
from b where close >= 8 and dv >= 3e6""")
con.execute("""
create temp table ev as
select ticker, fd, min(d) as d from (
  select M.ticker, q.fd, b.d from q join M on M.cik = q.cik join b on b.ticker = M.ticker
  where b.d > q.fd and b.d <= q.fd + interval 7 days) group by 1, 2""")
con.execute(f"""
copy (
  select distinct sym, cast(d as varchar) as d, arm from (
    select el.sym, el.d, 'H1_13D' as arm from ev join el on el.ticker = ev.ticker and el.d = ev.d
    union all
    select el.sym, el.d, 'H2_13D_LOW' from ev join el on el.ticker = ev.ticker and el.d = ev.d where el.rk * 2 <= el.nd
  ) order by 2, 1, 3
) to '{a.out}' (format parquet)""")
print("filings", len(F), "qualifying", con.execute("select count(*) from q").fetchone())
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, count(*) from '{a.out}' where arm='H1_13D' group by 1 order by 1").fetchall())
