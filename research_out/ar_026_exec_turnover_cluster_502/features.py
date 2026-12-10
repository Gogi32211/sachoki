"""AR_026_EXEC_TURNOVER_CLUSTER_502 — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip (every filing under the company's CIK, with the 8-K 'items' field; Item numbering exists
from 2004-08-23). Map: data/cik_map.parquet = delist_v1 ref_tickers (ticker = stitched chain id -> CIK, incl. delisted),
static copy (same as AR_021..AR_025). Blank-check SIC 6770 and filers without SIC excluded.
5.02 filing = 8-K (not 8-K/A) whose items contain 5.02 (departure/appointment of directors or officers) and NOT 5.07
  (annual-meeting vote results = routine board elections) and NOT 2.01 (completed acquisition = post-deal board reshuffle);
  exclusions decided from mechanism pre-seal. Distinct filing dates per CIK.
H1_TURMOIL (-1): a 5.02 filing date t whose previous distinct 5.02 date on the same CIK is within 90 calendar days
  (= second separate leadership-change filing inside a quarter), and no such trigger on the CIK in the prior 365 days.
  Mechanism: repeated officer/director departures signal internal conflict or bad news insiders see first; investors
  treat each 5.02 as routine boiler-plate; holders lose to informed sellers as the cause emerges.
Event day d = the chain's first bar with d > t (strictly after), d <= t + 7 calendar days.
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
            if "5.02" in its and "5.07" not in its and "2.01" not in its:
                rows.append((cik, fd))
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
F = pd.DataFrame(rows, columns=["cik", "fd"]).drop_duplicates()
F["fd"] = pd.to_datetime(F["fd"])
F = F.sort_values(["cik", "fd"]).reset_index(drop=True)
F["prev"] = F.groupby("cik")["fd"].shift(1)
F["trig"] = (F["fd"] - F["prev"]).dt.days <= 90
T = F[F.trig][["cik", "fd"]].copy()
# first trigger in 365 days: previous trigger (any, qualifying or not) > 365 days before
T["ptrig"] = T.groupby("cik")["fd"].shift(1)
T = T[T.ptrig.isna() | ((T["fd"] - T["ptrig"]).dt.days > 365)][["cik", "fd"]]
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("q", T); con.register("M", m)
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0""")
con.execute("""
create temp table ev as
select ticker, fd, min(d) as d from (
  select M.ticker, q.fd, b.d from q join M on M.cik = q.cik join b on b.ticker = M.ticker
  where b.d > q.fd and b.d <= q.fd + interval 7 days) group by 1, 2""")
con.execute(f"""
copy (
  select distinct b.sym, cast(b.d as varchar) as d, 'H1_TURMOIL' as arm from ev join b on b.ticker = ev.ticker and b.d = ev.d
  where b.close >= 8 and b.dv >= 3e6
  order by 2, 1, 3
) to '{a.out}' (format parquet)""")
print("5.02 filing dates", len(F), "skipped ciks (6770/no sic)", nskip, "qualifying triggers", len(T))
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, count(*) from '{a.out}' group by 1 order by 1").fetchall())
