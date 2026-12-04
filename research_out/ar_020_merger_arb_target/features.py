"""AR_020_MERGER_ARB_TARGET — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip (every filing listed under the company's CIK, incl. subject-company filings such as SC TO-T,
as found in AR_013 for SC 13D). Deal-start filings on a TARGET:
  PREM14A / DEFM14A = (preliminary / definitive) merger proxy — the company's holders vote on being acquired
                      (dilution accepted: an acquirer issuing stock also files one — metadata cannot tell);
  SC TO-T           = third-party tender offer for the company's shares (listed under the subject CIK);
  SC 14D9           = the company's own solicitation/recommendation statement in response to a tender offer.
Exact form match (amendments '/A' and pre-commencement 'SC 14D9-C' not used).
Map: data/cik_map.parquet = delist_v1 ref_tickers (ticker = stitched chain id → CIK, incl. delisted), static copy.
Filers without SIC are excluded (static, current SIC).
Qualifying = no other form of the SAME arm's set on the CIK in the prior 365 calendar days (same-day duplicates = one).
Event day d = the chain's first bar with d > filingDate (strictly after: acceptance time not trusted), d ≤ filingDate + 7
calendar days. Must be Book21-eligible on d: close ≥ 8 and close × avg_vol_20d ≥ 3 M.
H1_DEAL   (+1): first PREM14A / DEFM14A / SC TO-T / SC 14D9 in 365 d → booster (target earns the arbitrage spread).
Pre-seal (features-only count, --until 2012-12-31): a tender-only arm (SC TO-T / SC 14D9) gave 219 liquid events (< 300)
→ dropped; H1 2004-12 ≈ 454 events / 395 days / 426 symbols.
A series that ends at deal close inside 60 bars exits at its last known close (Book21 ended_ok, DELIST_V1).
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet")
ARMS = {"H1_DEAL": {"PREM14A", "DEFM14A", "SC TO-T", "SC 14D9"}}
ALL = set().union(*ARMS.values())
m = pd.read_parquet(MAP)
ciks = sorted(set(m.cik))
z = zipfile.ZipFile(SUB); names = set(z.namelist())
rows = []
def add(cik, blk):
    for f, fd, acc in zip(blk["form"], blk["filingDate"], blk["accessionNumber"]):
        if f in ALL and fd <= a.until:
            rows.append((cik, f, fd, acc))
nsic = 0
for cik in ciks:
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n))
    try: sic = int(str(d.get("sic") or "0"))
    except ValueError: sic = 0
    if sic == 0:
        nsic += 1; continue
    add(cik, d["filings"]["recent"])
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: add(cik, json.loads(z.read(fl["name"])))
F = pd.DataFrame(rows, columns=["cik", "form", "fd", "acc"]).drop_duplicates("acc")
F["fd"] = pd.to_datetime(F["fd"])
parts = []
for arm, forms in ARMS.items():
    g = F[F.form.isin(forms)][["cik", "fd"]].copy(); g["arm"] = arm; parts.append(g)
FA = pd.concat(parts, ignore_index=True)
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("FA", FA); con.register("M", m)
con.execute("""
create temp table q as
select distinct arm, cik, fd from (
  select arm, cik, fd,
    count(*) over (partition by arm, cik order by fd range between interval 365 days preceding and current row) as n365,
    count(*) over (partition by arm, cik, fd) as nsame
  from FA
) where n365 = nsame""")
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0""")
con.execute("create temp table el as select ticker, sym, d from b where close >= 8 and dv >= 3e6")
con.execute("""
create temp table ev as
select arm, ticker, fd, min(d) as d from (
  select q.arm, M.ticker, q.fd, b.d from q join M on M.cik = q.cik join b on b.ticker = M.ticker
  where b.d > q.fd and b.d <= q.fd + interval 7 days) group by 1, 2, 3""")
con.execute(f"""
copy (
  select distinct el.sym, cast(el.d as varchar) as d, ev.arm
  from ev join el on el.ticker = ev.ticker and el.d = ev.d
  order by 2, 1, 3
) to '{a.out}' (format parquet)""")
print("filings", F.form.value_counts().to_dict(), "no-sic ciks skipped", nsic,
      "qualifying", con.execute("select arm, count(*) from q group by 1").fetchall())
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
print("by year", con.execute(f"select arm, substr(d,1,4) y, count(*) from '{a.out}' group by 1,2 order by 1,2").fetchall())
