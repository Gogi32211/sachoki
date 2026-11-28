"""AR_014_LATE_FILING_NT — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip (every filing listed under the company's CIK). Late-filing notices under Rule 12b-25:
forms 'NT 10-K', 'NT 10-Q', 'NT 10-KSB', 'NT 10-QSB' (originals only, no /A).
Map: data/cik_map.parquet = delist_v1 ref_tickers (ticker = stitched chain id → CIK, incl. delisted), static copy.
Qualifying notice = no other NT notice (any of the four forms) on the CIK in the prior 365 calendar days.
Event day d = the chain's first bar with d > filingDate (strictly after: no trust in acceptance time), d ≤ filingDate + 7
calendar days. Must be Book21-eligible on d: close ≥ 8 and close × avg_vol_20d ≥ 3 M.
H1_NT    (−1): every qualifying notice → veto.
(An annual-only arm was dropped before sealing: 215 MINE events < 300 = a certain STOP; no outcome was seen.)
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet")
FORMS = {"NT 10-K": 1, "NT 10-KSB": 1, "NT 10-Q": 0, "NT 10-QSB": 0}
m = pd.read_parquet(MAP)
ciks = sorted(set(m.cik))
z = zipfile.ZipFile(SUB); names = set(z.namelist())
rows = []
def add(cik, blk):
    for f, fd, acc in zip(blk["form"], blk["filingDate"], blk["accessionNumber"]):
        if f in FORMS and fd <= a.until:
            rows.append((cik, fd, acc, FORMS[f]))
for cik in ciks:
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n)); add(cik, d["filings"]["recent"])
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: add(cik, json.loads(z.read(fl["name"])))
F = pd.DataFrame(rows, columns=["cik", "fd", "acc", "annual"]).drop_duplicates("acc")
F["fd"] = pd.to_datetime(F["fd"])
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("F", F); con.register("M", m)
# qualifying: no NT on the CIK in the prior 365 days (same-day duplicates = one event; annual if any is annual)
con.execute("""
create temp table q as
select cik, fd, max(annual) as annual from (
  select cik, fd, annual,
    count(*) over (partition by cik order by fd range between interval 365 days preceding and current row) as n365,
    count(*) over (partition by cik, fd) as nsame
  from F
) where n365 = nsame
group by cik, fd""")
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and cast(d as date) >= date '2003-09-01' and close > 0""")
con.execute("create temp table el as select ticker, sym, d from b where close >= 8 and dv >= 3e6")
con.execute("""
create temp table ev as
select ticker, fd, max(annual) as annual, min(d) as d from (
  select M.ticker, q.fd, q.annual, b.d from q join M on M.cik = q.cik join b on b.ticker = M.ticker
  where b.d > q.fd and b.d <= q.fd + interval 7 days) group by 1, 2""")
con.execute(f"""
copy (
  select distinct sym, cast(d as varchar) as d, arm from (
    select el.sym, el.d, 'H1_NT' as arm from ev join el on el.ticker = ev.ticker and el.d = ev.d
  ) order by 2, 1, 3
) to '{a.out}' (format parquet)""")
print("filings", len(F), "qualifying", con.execute("select count(*) from q").fetchone())
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, count(*) from '{a.out}' where arm='H1_NT' group by 1 order by 1").fetchall())
