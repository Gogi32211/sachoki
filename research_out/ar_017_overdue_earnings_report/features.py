"""AR_017_OVERDUE_EARNINGS_REPORT — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip. Earnings releases = original 8-K filings whose items field contains '2.02'
(Results of Operations; item regime from Aug 2004). Map: data/cik_map.parquet = delist_v1 ref_tickers (static copy).
Reference report f = a 2.02 filing with no other 2.02 filing on the CIK in (f, f+45 days] (= last filing of a
pre-announcement/report cluster; monthly-sales filers give few references). Its year-later twin is expected ~f+365.
Event day d = the chain's first bar with f+372 < d ≤ f+379 calendar days (≈ 5 sessions overdue), when, using only
filings dated ≤ d:
  - no 2.02 filing on the CIK in [f+320, d]  (this year's report / pre-announcement has not appeared), and
  - ≥ 3 2.02 filings on the CIK in [d-400, d] (a regular quarterly reporter).
All filings used are ≤ d (f+45 < d), so the reference rule is causal. One event per ticker per 60 days (first).
Book21-eligible on d: close ≥ 8 and close × avg_vol_20d ≥ 3 M.
H1_OVERDUE (−1): every overdue event → veto.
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
    items = blk.get("items") or [""] * len(blk["form"])
    for f, fd, it in zip(blk["form"], blk["filingDate"], items):
        if f == "8-K" and it and "2.02" in it and fd <= a.until:
            rows.append((cik, fd))
for cik in ciks:
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n)); add(cik, d["filings"]["recent"])
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: add(cik, json.loads(z.read(fl["name"])))
R = pd.DataFrame(rows, columns=["cik", "fd"]).drop_duplicates().sort_values(["cik", "fd"]).reset_index(drop=True)
R["fd"] = pd.to_datetime(R["fd"]).dt.date
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("R_df", R); con.register("M", m)
con.execute("create temp table r as select cik, cast(fd as date) as fd from R_df")
con.execute("""
create temp table ref as
select f.cik, f.fd from r f
where not exists (select 1 from r g where g.cik = f.cik and g.fd > f.fd and g.fd <= f.fd + interval 45 days)""")
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and cast(d as date) >= date '2004-08-01' and close > 0""")
con.execute("""
create temp table c as
select M.ticker, M.cik, ref.fd, min(b.d) as d
from ref join M on M.cik = ref.cik join b on b.ticker = M.ticker
where b.d > ref.fd + interval 372 days and b.d <= ref.fd + interval 379 days
group by 1, 2, 3""")
con.execute("""
create temp table ok as
select c.* from c
where not exists (select 1 from r where r.cik = c.cik and r.fd >= c.fd + interval 320 days and r.fd <= c.d)
  and (select count(*) from r where r.cik = c.cik and r.fd >= c.d - interval 400 days and r.fd <= c.d) >= 3""")
# one event per ticker per 60 days: keep an event only if no earlier kept-candidate within 60 days (greedy, by date)
ok = con.execute("select ticker, d from ok order by ticker, d").df()
keep = []; last = {}
for t, d in zip(ok.ticker, ok.d):
    p = last.get(t)
    if p is None or (pd.Timestamp(d) - pd.Timestamp(p)).days > 60:
        keep.append((t, d)); last[t] = d
K = pd.DataFrame(keep, columns=["ticker", "d"]); con.register("K", K)
con.execute("create temp table el as select ticker, sym, d from b where close >= 8 and dv >= 3e6")
con.execute(f"""
copy (
  select distinct sym, cast(d as varchar) as d, arm from (
    select el.sym, el.d, 'H1_OVERDUE' as arm from K join el on el.ticker = K.ticker and el.d = cast(K.d as date)
  ) order by 2, 1, 3
) to '{a.out}' (format parquet)""")
print("2.02 filings", len(R), "refs", con.execute("select count(*) from ref").fetchone(), "overdue (all)", len(K))
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, count(*) from '{a.out}' group by 1 order by 1").fetchall())
