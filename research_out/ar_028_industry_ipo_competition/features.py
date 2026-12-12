"""AR_028_INDUSTRY_IPO_COMPETITION — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip, ALL CIK files (not only mapped tickers) -> IPO dates per SIC3.
IPO = a CIK (SIC known, not 6770 blank-check / 6726 investment trusts / 67xx funds-holding offices 6700-6799 except 6798 REIT)
  whose first 424B4 or 424B1 (final IPO prospectus) is filed at date t1 with NO 10-K / 10-K405 / 10-KSB / 10-Q / 10-QSB / 20-F
  filed before t1 (= not yet a reporting company -> new listing, not a seasoned offering). IPO date = t1 (public filing date).
Wave trigger for SIC3 s at an IPO date t: n90 = #IPOs in s with date in (t-90, t]; base = #IPOs in s in (t-90-1095, t-90]
  x 90/1095 (trailing 3-year average per 90 days). Trigger if n90 >= 2 and n90 >= 2 x base (abnormal IPO wave; ex-ante).
Incumbents: data/cik_map.parquet (ticker = stitched chain id -> CIK, static copy as in AR_021..027), SIC3 of the CIK = s,
  chain has >= 250 bars before d (seasoned incumbent; excludes the new entrants themselves), CIK not an IPO in (d-365, d].
Event day d = the incumbent chain's first bar with t < d <= t + 7 calendar days, Book21-eligible on d (close >= 8,
  close x avg_vol_20d >= 3 M). One event per incumbent per 63 bars (first trigger kept).
H1_IPO_WAVE (-1): Hsu-Reed-Rocholl competitive effect: new public rivals with fresh capital erode incumbents; slow pricing.
All inputs dated <= d (filing dates <= until; bars <= until).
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
ipos, sics = [], {}
def scan(blk, acc):
    for f, fd in zip(blk["form"], blk["filingDate"]):
        if fd > a.until: continue
        if f in PROS: acc["p"] = fd if acc["p"] is None else min(acc["p"], fd)
        elif f in REPORTS: acc["r"] = fd if acc["r"] is None else min(acc["r"], fd)
for n in sorted(names):
    if not n.startswith("CIK") or "-submissions-" in n: continue
    d = json.loads(z.read(n))
    try: sic = int(str(d.get("sic") or "0"))
    except ValueError: sic = 0
    cik = n[3:13]
    if sic: sics[cik] = sic
    if sic == 0 or (6700 <= sic <= 6799 and sic != 6798): continue
    rec = d["filings"]["recent"]
    acc = {"p": None, "r": None}
    scan(rec, acc)
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: scan(json.loads(z.read(fl["name"])), acc)
    if acc["p"] and (acc["r"] is None or acc["r"] > acc["p"]):
        ipos.append((cik, sic // 10, acc["p"]))
I = pd.DataFrame(ipos, columns=["cik", "s", "t"]); I["t"] = pd.to_datetime(I["t"])
I = I.sort_values(["s", "t", "cik"]).reset_index(drop=True)
trig = []
for s, g in I.groupby("s"):
    ts = g["t"].values
    for t in sorted(set(g["t"])):
        tt = pd.Timestamp(t)
        n90 = ((g["t"] > tt - pd.Timedelta(days=90)) & (g["t"] <= tt)).sum()
        nb = ((g["t"] > tt - pd.Timedelta(days=90 + 1095)) & (g["t"] <= tt - pd.Timedelta(days=90))).sum()
        if n90 >= 2 and n90 >= 2 * nb * 90 / 1095:
            trig.append((s, tt))
T = pd.DataFrame(trig, columns=["s", "t"])
m = m.copy(); m["sic"] = m["cik"].map(sics); m = m.dropna(subset=["sic"]); m["s"] = (m["sic"].astype(int) // 10)
m = m[~((m["sic"] >= 6700) & (m["sic"] <= 6799) & (m["sic"] != 6798))]
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("T", T); con.register("M", m[["ticker", "cik", "s"]]); con.register("I", I[["cik", "t"]])
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv,
       row_number() over (partition by ticker order by cast(d as date)) as bi
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0""")
con.execute("""
create temp table c as
select M.ticker, T.t, min(b.d) as d from T join M on M.s = T.s join b on b.ticker = M.ticker
where b.d > T.t and b.d <= T.t + interval 7 days group by 1, 2""")
con.execute("""
create temp table e as
select c.ticker, c.d, b.sym, b.bi from c join b on b.ticker = c.ticker and b.d = c.d
where b.close >= 8 and b.dv >= 3e6 and b.bi > 250
  and not exists (select 1 from I join M on M.cik = I.cik where M.ticker = c.ticker
                  and I.t > c.d - interval 365 days and I.t <= c.d)""")
ev = con.execute("select distinct ticker, d, sym, bi from e order by ticker, d").df()
keep, last = [], {}
for r in ev.itertuples(index=False):
    lb = last.get(r.ticker)
    if lb is None or r.bi - lb >= 63:
        keep.append((r.sym, str(r.d)[:10], "H1_IPO_WAVE")); last[r.ticker] = r.bi
E = pd.DataFrame(keep, columns=["sym", "d", "arm"]).drop_duplicates().sort_values(["d", "sym", "arm"]).reset_index(drop=True)
E.to_parquet(a.out, index=False)
print("IPOs", len(I), "since 2004", int((I.t >= "2004-01-01").sum()), "wave triggers", len(T), "since 2004", int((T.t >= "2004-01-01").sum()))
print("events", len(E), "days", E.d.nunique(), "syms", E.sym.nunique(), E.d.min(), E.d.max())
print("by year", E.groupby(E.d.str[:4]).size().to_dict())
