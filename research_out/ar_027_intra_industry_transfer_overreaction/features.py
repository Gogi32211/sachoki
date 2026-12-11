"""AR_027_INTRA_INDUSTRY_TRANSFER_OVERREACTION — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Thomas & Zhang (2008): investors over-extrapolate early same-industry earnings news to not-yet-reported peers; the late
announcer's own report reverses it.
Source: SEC submissions.zip — earnings releases = 8-K filings whose items contain '2.02' (item regime from Aug 2004);
industry = 3-digit SIC of the CIK (submissions 'sic'; 67xx funds/trusts/SPACs, 99xx and missing excluded).
Map: data/cik_map.parquet = delist_v1 ref_tickers ticker→CIK (static copy, incl. delisted).
Calendar: sessions = dates with ≥ 500 stitched bars; session(fd) = first session ≥ filingDate.
Late-announcer trigger (per CIK, as AR_017): reference f = a 2.02 filing with no other 2.02 on the CIK in (f, f+45 d].
Its same-quarter twin is expected ≈ f+364. Trigger d = the chain's first bar with f+350 < d ≤ f+357 calendar days, when
(filings ≤ d only): no 2.02 on the CIK in [f+300, d] (not reported yet) and ≥ 3 2.02 filings in [d−400, d].
Early announcers = OTHER CIKs with the same SIC3 and a 2.02 filing in [d−35, d]; need ≥ 3 distinct.
Transfer return TR = Σ over the union of sessions {session(fd_p), session(fd_p)+1} (≤ d) of the late firm's
(close/prev close − 1) − EW mean of the same session over Book21-eligible bars (close ≥ 8, close·avg_vol_20d ≥ 3 M).
Need ≥ 2 such sessions. Pool on d = all eligible triggers with trigger session in [d−20, d] (21 sessions, ≤ d);
pct = #(pool TR < own TR) / #pool, pool ≥ 20. Book21-eligible on d. One event per ticker per 60 days (first).
H1_TR_HIGH (−1): pct ≥ 0.8 (late firm rose with its peers' news → veto).
H2_TR_LOW  (+1): pct < 0.2 (late firm fell with its peers' news → booster).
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
rows, sics = [], []
def add(cik, blk):
    items = blk.get("items") or [""] * len(blk["form"])
    for f, fd, it in zip(blk["form"], blk["filingDate"], items):
        if f == "8-K" and it and "2.02" in it and fd <= a.until:
            rows.append((cik, fd))
for cik in ciks:
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n))
    sic = str(d.get("sic") or "").strip()
    if not sic.isdigit(): continue
    s = int(sic)
    if 6700 <= s < 6800 or s >= 9900: continue
    sics.append((cik, s // 10))
    add(cik, d["filings"]["recent"])
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: add(cik, json.loads(z.read(fl["name"])))
R = pd.DataFrame(rows, columns=["cik", "fd"]).drop_duplicates()
R["fd"] = pd.to_datetime(R["fd"]).dt.date
S = pd.DataFrame(sics, columns=["cik", "sic3"])
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("R_df", R); con.register("M", m); con.register("S_df", S)
con.execute("create temp table r as select cik, cast(fd as date) as fd from R_df")
con.execute("create temp table sic as select * from S_df")
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv,
       close / lag(close) over (partition by ticker order by d) - 1 as ret
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and cast(d as date) >= date '2004-06-01' and close > 0""")
con.execute("""create temp table cal as
select d, row_number() over (order by d) as i from (select d from b group by d having count(*) >= 500)""")
con.execute("create temp table bi as select b.*, cal.i, (b.close >= 8 and b.dv >= 3e6) as elig from b join cal using (d)")
con.execute("""create temp table mk as select i, avg(ret) as mret from bi
where elig and ret is not null and ret > -0.9 and ret < 3 group by i""")
con.execute("""create temp table ar as select bi.ticker, bi.i, bi.ret - mk.mret as ab from bi join mk using (i)
where bi.ret is not null""")
# peer announcement sessions
con.execute("""create temp table pf as
select r.cik, sic.sic3, r.fd, (select min(i) from cal where cal.d >= r.fd) as s0
from r join sic using (cik)""")
con.execute("""
create temp table ref as
select f.cik, f.fd from r f
where not exists (select 1 from r g where g.cik = f.cik and g.fd > f.fd and g.fd <= f.fd + interval 45 days)""")
con.execute("""
create temp table c0 as
select M.ticker, M.cik, ref.fd, min(bi.d) as d
from ref join M on M.cik = ref.cik join bi on bi.ticker = M.ticker
where bi.d > ref.fd + interval 350 days and bi.d <= ref.fd + interval 357 days
group by 1, 2, 3""")
con.execute("""
create temp table c as
select c0.ticker, c0.cik, c0.d, bi.i, sic.sic3, bi.sym from c0
join bi on bi.ticker = c0.ticker and bi.d = c0.d join sic on sic.cik = c0.cik
where bi.elig
  and not exists (select 1 from r where r.cik = c0.cik and r.fd >= c0.fd + interval 300 days and r.fd <= c0.d)
  and (select count(*) from r where r.cik = c0.cik and r.fd >= c0.d - interval 400 days and r.fd <= c0.d) >= 3""")
con.execute("""
create temp table cp as
select c.ticker, c.d, c.i, pf.cik as pcik, pf.s0 from c join pf
  on pf.sic3 = c.sic3 and pf.cik <> c.cik and pf.fd >= c.d - interval 35 days and pf.fd <= c.d""")
con.execute("""
create temp table tr as
with np as (select ticker, d, count(distinct pcik) as npeer from cp group by 1, 2),
ss as (select distinct ticker, d, i, s from (
         select ticker, d, i, s0 as s from cp union all select ticker, d, i, s0 + 1 as s from cp) where s <= i),
t as (select ss.ticker, ss.d, sum(ar.ab) as tr, count(ar.ab) as ns
      from ss join ar on ar.ticker = ss.ticker and ar.i = ss.s group by 1, 2)
select c.sym, c.ticker, c.d, c.i, t.tr, t.ns, np.npeer from c
join np using (ticker, d) join t using (ticker, d) where np.npeer >= 3 and t.ns >= 2""")
con.execute("""
create temp table pc as
select x.sym, x.ticker, x.d, x.tr,
  (select count(*) from tr y where y.i between x.i - 20 and x.i and y.tr < x.tr) as nlow,
  (select count(*) from tr y where y.i between x.i - 20 and x.i) as npool
from tr x""")
ok = con.execute("select ticker, sym, d, nlow * 1.0 / npool as pct from pc where npool >= 20 order by ticker, d").df()
keep = []; last = {}
for t, s, d, p in zip(ok.ticker, ok.sym, ok.d, ok.pct):
    q = last.get(t)
    if q is None or (pd.Timestamp(d) - pd.Timestamp(q)).days > 60:
        last[t] = d
        if p >= 0.8: keep.append((s, str(pd.Timestamp(d).date()), "H1_TR_HIGH"))
        elif p < 0.2: keep.append((s, str(pd.Timestamp(d).date()), "H2_TR_LOW"))
E = pd.DataFrame(keep, columns=["sym", "d", "arm"]).drop_duplicates().sort_values(["d", "sym", "arm"])
E.to_parquet(a.out, index=False)
print("2.02 filings", len(R), "sic ciks", len(S), "triggers c", con.execute("select count(*) from c").fetchone(),
      "with TR", con.execute("select count(*) from tr").fetchone(), "pooled", len(ok))
print("events", E.groupby("arm").agg(n=("sym", "size"), days=("d", "nunique"), tick=("sym", "nunique"), lo=("d", "min"), hi=("d", "max")).to_dict("index"))
E["y"] = E.d.str[:4]
print("by year", E.groupby(["arm", "y"]).size().unstack(0).fillna(0).astype(int).to_dict("index"))
