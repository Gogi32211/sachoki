"""AR_041_STOCK_MERGER_S4_ACQUIRER — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip (form + filingDate of every filing under the company's CIK). Map: data/cik_map.parquet =
delist_v1 ref_tickers (ticker = stitched chain id -> CIK, incl. delisted), static copy (same as AR_022).
Stock merger registration = form 'S-4' (not S-4/A, S-4EF, S-4MEF) with at least one form '425' (Rule 425 merger
communication) under the same CIK in the 180 calendar days up to and including the S-4 filing date. The 425 condition
separates share-financed mergers from debt exchange offers, which also use S-4 (checked on names, no outcomes).
Qualifying = no other such S-4 on the CIK in the prior 180 calendar days (same-day duplicates = one).
Blank-check SIC 6770 and filers without SIC excluded (static, current SIC); financials are kept.
Event day d = the chain's first bar with d > filingDate (strictly after), d <= filingDate + 7 calendar days; the chain has
>= 59 earlier bars; Book21-eligible on d: close >= 8 and close x avg_vol_20d >= 3 M.
H1_STOCK_ACQUIRER (-1). All inputs dated <= d.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet")
m = pd.read_parquet(MAP)
z = zipfile.ZipFile(SUB); names = set(z.namelist())
rows = []
def add(cik, blk):
    for f, fd in zip(blk["form"], blk["filingDate"]):
        if f in ("S-4", "425") and fd <= a.until: rows.append((cik, f, fd))
for cik in sorted(set(m.cik)):
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n))
    try: sic = int(str(d.get("sic") or "0"))
    except ValueError: sic = 0
    if sic == 0 or sic == 6770: continue
    add(cik, d["filings"]["recent"])
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: add(cik, json.loads(z.read(fl["name"])))
F = pd.DataFrame(rows, columns=["cik", "form", "fd"]).drop_duplicates(); F["fd"] = pd.to_datetime(F["fd"])
con = duckdb.connect(); con.execute("set memory_limit='5GB'; set threads=4")
con.register("F", F); con.register("M", m)
con.execute("""create temp table s as select distinct s.cik, s.fd from F s join F g on g.cik = s.cik and g.form = '425'
  and g.fd between s.fd - interval 180 days and s.fd where s.form = 'S-4'""")
con.execute("""create temp table q as select cik, fd from s where not exists (select 1 from s p
  where p.cik = s.cik and p.fd < s.fd and p.fd >= s.fd - interval 180 days)""")
con.execute(f"""create temp table b as select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv,
  row_number() over (partition by ticker order by cast(d as date)) as bi
  from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0""")
con.execute("""create temp table ev as select M.ticker, q.fd, min(b.d) as d from q join M on M.cik = q.cik
  join b on b.ticker = M.ticker where b.d > q.fd and b.d <= q.fd + interval 7 days group by 1, 2""")
con.execute(f"""copy (select distinct b.sym, cast(b.d as varchar) as d, 'H1_STOCK_ACQUIRER' as arm
  from ev join b on b.ticker = ev.ticker and b.d = ev.d where b.close >= 8 and b.dv >= 3e6 and b.bi >= 60
  order by 2, 1) to '{a.out}' (format parquet)""")
print("S-4 with 425", con.execute("select count(*) from s").fetchone(), "qualifying", con.execute("select count(*) from q").fetchone())
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
