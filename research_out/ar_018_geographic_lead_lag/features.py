"""AR_018_GEOGRAPHIC_LEAD_LAG — features (no returns after day d are read).
Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Location = SEC submissions.zip addresses.business (city, stateOrCountry), industry = 2-digit SIC of the CIK
(static, CURRENT values — HQ moves are noise; ticker→CIK = data/cik_map.parquet, delist_v1 ref_tickers copy).
US states only (2-letter codes, excl. foreign / blank), SIC 67xx (funds, trusts, REITs), 99xx and missing SIC excluded.
Per ticker chain on the close of d: r21 = product of the last 21 daily returns (22 consecutive chain bars, no seam
|ln(1+r)| > 0.69 in the window). Formation days = Fridays only (weekly). Day d LIQUID set = Book21 eligibility
(close ≥ 8, close × avg_vol_20d ≥ 3 M); one row per CIK per day (highest $vol ticker).
G21(stock) = equal mean r21 of the same-day liquid firms with the same (city, state) and a DIFFERENT sic2 (≥ 5 peers).
Focal stocks with G21 defined are ranked on d into quintiles (order by G21, sym).
H1_GEO_UP   (+1): top G21 quintile → booster (city peers in other industries rose, focal stock follows).
H2_GEO_DOWN (−1): bottom G21 quintile → veto.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet")
US = set("AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK OR PA "
         "RI SC SD TN TX UT VT VA WA WV WI WY PR".split())
m = pd.read_parquet(MAP)
z = zipfile.ZipFile(SUB); names = set(z.namelist())
geo = []
for cik in sorted(set(m.cik)):
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n))
    ad = (d.get("addresses") or {}).get("business") or {}
    city = " ".join((ad.get("city") or "").upper().replace(".", " ").replace(",", " ").split())
    st = (ad.get("stateOrCountry") or "").upper().strip()
    sic = str(d.get("sic") or "").strip()
    if not city or st not in US or not sic.isdigit(): continue
    s2 = int(sic) // 100
    if s2 in (67, 99): continue
    geo.append((cik, city, st, s2))
G = pd.DataFrame(geo, columns=["cik", "city", "st", "sic2"])
GM = m.merge(G, on="cik")[["ticker", "cik", "city", "st", "sic2"]]
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("GM", GM)
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, avg_vol_20d, close / lag(close) over w - 1 as r
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0
window w as (partition by ticker order by d)""")
con.execute("""
create temp table f as
select ticker, sym, d, close, avg_vol_20d,
       exp(sum(ln(1 + r)) over w20) - 1 as r21, count(r) over w20 as n21,
       sum(case when abs(ln(1 + r)) > 0.69 then 1 else 0 end) over w20 as bad21
from b where r > -1 window w20 as (partition by ticker order by d rows between 20 preceding and current row)""")
con.execute("""
create temp table x0 as
select f.sym, f.d, f.r21, f.close * f.avg_vol_20d as dv, g.cik, g.city, g.st, g.sic2
from f join GM g on g.ticker = f.ticker
where f.n21 = 21 and f.bad21 = 0 and f.close >= 8 and f.close * f.avg_vol_20d >= 3e6
  and f.d >= date '2003-11-01' and dayofweek(f.d) = 5""")
con.execute("""
create temp table x as
select * from (select *, row_number() over (partition by d, cik order by dv desc, sym) as rn from x0) where rn = 1""")
# city × sic2 sums → other-industry peer mean = (city total − own-industry total) / (n_city − n_ind)
con.execute("create temp table cs as select d, city, st, sum(r21) as s, count(*) as n from x group by 1, 2, 3")
con.execute("create temp table ci as select d, city, st, sic2, sum(r21) as s, count(*) as n from x group by 1, 2, 3, 4")
con.execute("""
create temp table g as
select x.sym, x.d, (cs.s - ci.s) / (cs.n - ci.n) as g21, cs.n - ci.n as npeer
from x join cs using (d, city, st) join ci using (d, city, st, sic2)
where cs.n - ci.n >= 5""")
con.execute("create temp table q as select sym, d, g21, ntile(5) over (partition by d order by g21, sym) as qq from g")
con.execute(f"""
copy (
  select sym, cast(d as varchar) as d, case when qq = 5 then 'H1_GEO_UP' else 'H2_GEO_DOWN' end as arm
  from q where qq in (1, 5) order by 2, 1, 3
) to '{a.out}' (format parquet)""")
print("geo CIKs", len(G), "mapped tickers", len(GM), "focal rows", con.execute("select count(*), count(distinct d), avg(npeer) from g").fetchone())
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
print("MINE", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym) from '{a.out}' where d <= '2012-12-31' group by 1").fetchall())
