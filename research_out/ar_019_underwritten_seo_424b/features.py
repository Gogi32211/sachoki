"""AR_019_UNDERWRITTEN_SEO_424B — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip (every filing listed under the company's CIK). Final prospectuses of new-money public
offerings by the issuer: forms '424B1', '424B4' (non-shelf underwritten) and '424B5' (shelf take-down supplement — the
main route for SEOs after 2008; equity OR debt, not separable from metadata). 424B2 (mostly MTN/debt), 424B3 (resale /
merger) and 424B7 (selling holders) are NOT used. Design changed pre-seal (features-only count): 424B1/B4 alone gave
185 liquid 2004-12 events (< 300 floor; B4 is mostly IPOs) → the arm = external-financing event (Bradshaw-Richardson-
Sloan), equity-dominant. Map: data/cik_map.parquet = delist_v1 ref_tickers (ticker = stitched chain id → CIK, incl.
delisted), static copy. Financial filers (current SIC 6000-6799: banks, insurers, REITs, trusts — mostly debt /
preferred / trust units on 424B) and filers without SIC are excluded (static, current SIC).
Qualifying offer = no other 424B1/424B4/424B5 on the CIK in the prior 365 calendar days (same-day duplicates = one event).
Seasoned = the chain has ≥ 60 bars strictly before the event day (excludes the IPO prospectus itself; bars start
2003-09-10 so every chain listed by then qualifies from Jan 2004).
Event day d = the chain's first bar with d > filingDate (strictly after: no trust in acceptance time), d ≤ filingDate + 7
calendar days. Must be Book21-eligible on d: close ≥ 8 and close × avg_vol_20d ≥ 3 M.
H1_SEO (−1): every qualifying seasoned public offering (first 424B1/B4/B5 in 365 d) → veto.
Known dilution (accepted, not filtered — metadata cannot tell): pure secondary (selling-holder) offerings, units /
debt / converts of non-financial firms on 424B1/B4/B5, ATM programme supplements.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet")
FORMS = {"424B1", "424B4", "424B5"}
m = pd.read_parquet(MAP)
ciks = sorted(set(m.cik))
z = zipfile.ZipFile(SUB); names = set(z.namelist())
rows = []
def add(cik, blk):
    for f, fd, acc in zip(blk["form"], blk["filingDate"], blk["accessionNumber"]):
        if f in FORMS and fd <= a.until:
            rows.append((cik, fd, acc))
nfin = 0
for cik in ciks:
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n))
    try: sic = int(str(d.get("sic") or "0"))
    except ValueError: sic = 0
    if sic == 0 or 6000 <= sic <= 6799:
        nfin += 1; continue
    add(cik, d["filings"]["recent"])
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: add(cik, json.loads(z.read(fl["name"])))
F = pd.DataFrame(rows, columns=["cik", "fd", "acc"]).drop_duplicates("acc")
F["fd"] = pd.to_datetime(F["fd"])
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("F", F); con.register("M", m)
con.execute("""
create temp table q as
select distinct cik, fd from (
  select cik, fd,
    count(*) over (partition by cik order by fd range between interval 365 days preceding and current row) as n365,
    count(*) over (partition by cik, fd) as nsame
  from F
) where n365 = nsame""")
con.execute(f"""
create temp table b as
select ticker, sym, d, close, dv,
  row_number() over (partition by ticker order by d) - 1 as nprior
from (select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv
      from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0)""")
con.execute("create temp table el as select ticker, sym, d from b where close >= 8 and dv >= 3e6 and nprior >= 60")
con.execute("""
create temp table ev as
select ticker, fd, min(d) as d from (
  select M.ticker, q.fd, b.d from q join M on M.cik = q.cik join b on b.ticker = M.ticker
  where b.d > q.fd and b.d <= q.fd + interval 7 days) group by 1, 2""")
con.execute(f"""
copy (
  select distinct sym, cast(d as varchar) as d, arm from (
    select el.sym, el.d, 'H1_SEO' as arm from ev join el on el.ticker = ev.ticker and el.d = ev.d
  ) order by 2, 1, 3
) to '{a.out}' (format parquet)""")
print("filings", len(F), "fin/nosic ciks skipped", nfin, "qualifying", con.execute("select count(*) from q").fetchone())
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, count(*) from '{a.out}' where arm='H1_SEO' group by 1 order by 1").fetchall())
