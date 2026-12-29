"""AR_046_INFORMATION_INTENSITY_8K — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Idea I072 (Zhao 2017: firms that file 8-Ks more often have lower returns afterwards). The paper's exact measure could not be
read (paywall); the 365-day window, the $-volume sort and the 20 % tails are OUR definition, fixed before any outcome.
Source: SEC submissions.zip (form + filingDate). Map: data/cik_map.parquet (stitched chain id -> CIK, incl. delisted; static
copy, same as AR_021..AR_045).
N(d) = number of 8-K filings (not 8-K/A) of the CIK with d - 365 <= filingDate < d (calendar days, strictly before d).
SUB-UNIVERSE on d: mapped chain, SIC known and not 6700-6799 except 6798 (blank checks, trusts, funds), the CIK filed a
  10-K / 10-Q family report in the prior 200 days (so foreign 6-K filers and dead CIKs are out) and its first such report is
  >= 365 days old (a full window of 8-K duty), close >= 8, close x avg_vol_20d >= 3 M.
Sort: within the day's $-volume quintile, mid-rank of N (all ties get the same rank, none is split by name).
H1_MANY_8K (-1): mid-rank >= 0.80.   H2_FEW_8K (+1): mid-rank <= 0.20.   State arms, every eligible day.
All inputs dated <= d (SIC and map are static).
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, multiprocessing as mp, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
m = pd.read_parquet(os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet"))[["ticker", "cik"]].drop_duplicates()
REPORTS = {"10-K", "10-K405", "10-KSB", "10-KSB40", "10-KT", "10-Q", "10-QSB", "10-QT"}
def scan(ciks):
    z = zipfile.ZipFile(SUB); names = set(z.namelist()); out = []
    for cik in ciks:
        n = f"CIK{cik}.json"
        if n not in names: continue
        d = json.loads(z.read(n))
        try: sic = int(str(d.get("sic") or "0"))
        except ValueError: sic = 0
        if sic == 0 or (6700 <= sic <= 6799 and sic != 6798): continue
        blks = [d["filings"]["recent"]] + [json.loads(z.read(f["name"])) for f in d["filings"].get("files", []) if f["name"] in names]
        for blk in blks:
            for f, fd, acc in zip(blk["form"], blk["filingDate"], blk["accessionNumber"]):
                if fd <= a.until and (f == "8-K" or f in REPORTS): out.append((cik, fd, acc, int(f == "8-K")))
    return out
ciks = sorted(set(m.cik))
with mp.get_context("fork").Pool(4) as pool:                 # own file handle per reader; result is sorted below
    rows = [r for part in pool.map(scan, [ciks[i::4] for i in range(4)]) for r in part]
R = pd.DataFrame(rows, columns=["cik", "fd", "acc", "k8"]).drop_duplicates(["cik", "acc"])
con = duckdb.connect(); con.execute("set memory_limit='5GB'; set threads=4")
con.register("R0", R); con.register("M", m)
con.execute("""create temp table k as select cik, fd, sum(c) over (partition by cik order by fd) cum
  from (select cik, cast(fd as date) fd, count(*) c from R0 where k8 = 1 group by 1, 2)""")
con.execute("create temp table r as select distinct cik, cast(fd as date) fd, min(cast(fd as date)) over (partition by cik) f0 from R0 where k8 = 0")
con.execute(f"""create temp table b as select s.ticker, s.sym, M.cik, cast(s.d as date) d, s.close * s.avg_vol_20d dv
  from '{STITCHED}' s join M on M.ticker = s.ticker
  where cast(s.d as date) <= date '{a.until}' and s.close >= 8 and s.close * s.avg_vol_20d >= 3e6""")
con.execute("create temp table b2 as select b.*, d - 1 as d1, d - 366 as d0 from b")
con.execute("""create temp table u as select x.ticker, x.sym, x.d, x.dv, coalesce(k1.cum, 0) - coalesce(k0.cum, 0) n
  from b2 x asof join r on r.cik = x.cik and r.fd <= x.d1
  asof left join k k1 on k1.cik = x.cik and k1.fd <= x.d1
  asof left join k k0 on k0.cik = x.cik and k0.fd <= x.d0
  where r.fd >= x.d - 200 and r.f0 <= x.d - 365""")
con.execute("""create temp table q as select *, ntile(5) over (partition by d order by dv, sym, ticker) vq from u""")
con.execute("""create temp table s as select *, (percent_rank() over w + cume_dist() over w) / 2 pr from q
  window w as (partition by d, vq order by n)""")
con.execute(f"""copy (select distinct sym, cast(d as varchar) d, '__universe__' arm from s
  union all select distinct sym, cast(d as varchar), 'H1_MANY_8K' from s where pr >= 0.80
  union all select distinct sym, cast(d as varchar), 'H2_FEW_8K' from s where pr <= 0.20 order by 2, 1, 3) to '{a.out}' (format parquet)""")
print("CIKs with filings", R.cik.nunique(), "8-Ks", int(R.k8.sum()))
print(con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1 order by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, arm, count(*) from '{a.out}' group by 1,2 order by 1,2").fetchall())
print("median N by year: arm hi / lo / all", con.execute("select year(d), median(n) filter (pr >= .8), median(n) filter (pr <= .2), median(n), avg((n=0)::int) from s group by 1 order by 1").fetchall())
