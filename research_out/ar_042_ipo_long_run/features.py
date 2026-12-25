"""AR_042_IPO_LONG_RUN — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip (form + filingDate). Map: data/cik_map.parquet = delist_v1 ref_tickers (stitched chain id -> CIK,
incl. delisted, static copy, same as AR_022..041; covers only ~40 % of the liquid chains that started in 2004-12).
IPO (AR_028 definition) = first 424B4 / 424B1 of the CIK at date t1 with no 10-K / 10-Q / 20-F family report filed on or before t1.
Chain check: a chain whose first bar is after 2003-09-30 must start within [t1 - 7, t1 + 14] calendar days; chains already
trading when the bar file begins (2003-09) are accepted on the SEC dates alone.
H1_IPO_YOUNG (-1): d in [t1 + 183, t1 + 1095] calendar days (months 7-36), every eligible day (state arm).
Universe = eligible days of ALL mapped operating-company chains (SIC known, not 6700-6799 except 6798 REIT), >= 60 bars, so the
arm is compared with chains that passed the same map; IPO chains' days before t1 + 183 are left out of the universe.
Eligible: close >= 8 and close x avg_vol_20d >= 3 M on d. All inputs dated <= d (SIC and map are static).
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet")
REPORTS = {"10-K", "10-K405", "10-KSB", "10-Q", "10-QSB", "20-F", "10-KT", "10-QT", "10-KSB40"}
PROS = {"424B4", "424B1"}
m = pd.read_parquet(MAP)
z = zipfile.ZipFile(SUB); names = set(z.namelist())
def scan(blk, acc):
    for f, fd in zip(blk["form"], blk["filingDate"]):
        if fd > a.until: continue
        if f in PROS: acc["p"] = fd if acc["p"] is None else min(acc["p"], fd)
        elif f in REPORTS: acc["r"] = fd if acc["r"] is None else min(acc["r"], fd)
ops, ipos = [], []
for cik in sorted(set(m.cik)):
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n))
    try: sic = int(str(d.get("sic") or "0"))
    except ValueError: sic = 0
    if sic == 0 or (6700 <= sic <= 6799 and sic != 6798): continue
    ops.append(cik); acc = {"p": None, "r": None}
    scan(d["filings"]["recent"], acc)
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: scan(json.loads(z.read(fl["name"])), acc)
    if acc["p"] and (acc["r"] is None or acc["r"] > acc["p"]): ipos.append((cik, acc["p"]))
I = pd.DataFrame(ipos, columns=["cik", "t1"]); I["t1"] = pd.to_datetime(I["t1"])
O = m[m.cik.isin(set(ops))][["ticker", "cik"]].drop_duplicates()
con = duckdb.connect(); con.execute("set memory_limit='5GB'; set threads=4")
con.register("I", I); con.register("O", O)
con.execute(f"""create temp table b as select s.ticker, s.sym, cast(s.d as date) as d, s.close, s.close * s.avg_vol_20d as dv,
  row_number() over (partition by s.ticker order by cast(s.d as date)) as bi
  from '{STITCHED}' s join O on O.ticker = s.ticker where cast(s.d as date) <= date '{a.until}' and s.close > 0""")
con.execute("""create temp table c as select O.ticker, cast(I.t1 as date) as t1 from O join I on I.cik = O.cik
  join (select ticker, min(d) as f from b group by 1) x on x.ticker = O.ticker
  where (x.f <= date '2003-09-30' and I.t1 <= x.f) or (x.f between I.t1 - interval 7 days and I.t1 + interval 14 days)""")
con.execute("""create temp table u as select b.sym, b.d, c.t1 from b left join c on c.ticker = b.ticker
  where b.close >= 8 and b.dv >= 3e6 and b.bi >= 60 and (c.t1 is null or b.d >= c.t1 + interval 183 days)""")
con.execute(f"""copy (select distinct sym, cast(d as varchar) as d, '__universe__' as arm from u
  union all select distinct sym, cast(d as varchar) as d, 'H1_IPO_YOUNG' as arm from u
  where t1 is not null and d <= t1 + interval 1095 days order by 2, 1, 3) to '{a.out}' (format parquet)""")
print("operating chains", len(O), "IPO CIKs", len(I), "IPO chains", con.execute("select count(*) from c").fetchone()[0])
print(con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1 order by 1").fetchall())
