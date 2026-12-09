"""AR_025_CONTRACT_TERMINATION_102 — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip (every filing under the company's CIK, with the 8-K 'items' field; Item numbering exists
from 2004-08-23). Map: data/cik_map.parquet = delist_v1 ref_tickers (ticker = stitched chain id -> CIK, incl. delisted),
static copy (same as AR_021..AR_024). Blank-check SIC 6770 and filers without SIC excluded.
H1_TERMINATE (-1): 8-K containing Item 1.02 (termination of a material definitive agreement) and NOT Item 1.01 (entry
  into a new agreement) and NOT Item 2.03 (new direct financial obligation) — those co-filings are mostly refinancings
  (old credit facility replaced by a new one), not a lost customer/supplier/licence; decided from mechanism pre-seal.
  Qualifying = the first such 8-K on the CIK in the prior 365 calendar days (same-day duplicates = one).
  Mechanism: Cohen-Frazzini 2008 economic links / Lerman-Livnat 2010 8-K under-reaction - the revenue loss is disclosed
  in a boiler-plate item and priced only when it shows up in the next quarter's results.
Event day d = the chain's first bar with d > filingDate (strictly after), d <= filingDate + 7 calendar days.
Book21-eligible on d: close >= 8 and close x avg_vol_20d >= 3 M. All inputs dated <= d.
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
        if f == "8-K" and it and fd <= a.until:
            its = {s.strip() for s in str(it).split(",")}
            if "1.02" in its and "1.01" not in its and "2.03" not in its:
                rows.append((cik, fd, "H1_TERMINATE"))
nskip = 0
for cik in ciks:
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n))
    try: sic = int(str(d.get("sic") or "0"))
    except ValueError: sic = 0
    if sic == 0 or sic == 6770:
        nskip += 1; continue
    add(cik, d["filings"]["recent"])
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: add(cik, json.loads(z.read(fl["name"])))
F = pd.DataFrame(rows, columns=["cik", "fd", "arm"]).drop_duplicates()
F["fd"] = pd.to_datetime(F["fd"])
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("F", F); con.register("M", m)
con.execute("""
create temp table q as
select distinct cik, fd, arm from (
  select cik, fd, arm,
    count(*) over (partition by cik, arm order by fd range between interval 365 days preceding and current row) as n365,
    count(*) over (partition by cik, arm, fd) as nsame
  from F
) where n365 = nsame""")
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0""")
con.execute("""
create temp table ev as
select ticker, arm, fd, min(d) as d from (
  select M.ticker, q.arm, q.fd, b.d from q join M on M.cik = q.cik join b on b.ticker = M.ticker
  where b.d > q.fd and b.d <= q.fd + interval 7 days) group by 1, 2, 3""")
con.execute(f"""
copy (
  select distinct b.sym, cast(b.d as varchar) as d, ev.arm from ev join b on b.ticker = ev.ticker and b.d = ev.d
  where b.close >= 8 and b.dv >= 3e6
  order by 2, 1, 3
) to '{a.out}' (format parquet)""")
print("8-K rows", len(F), "skipped ciks (6770/no sic)", nskip, "qualifying", con.execute("select arm, count(*) from q group by 1").fetchall())
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, arm, count(*) from '{a.out}' group by 1,2 order by 1,2").fetchall())
