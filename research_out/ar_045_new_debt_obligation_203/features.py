"""AR_045_NEW_DEBT_OBLIGATION_203 — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Idea I071 (Billett, Flannery & Garfinkel 2006: borrowers under-perform after a loan, like equity and public-debt issuers).
Source: SEC submissions.zip 8-K 'items' field (item numbering exists from 2004-08-23). Map: data/cik_map.parquet
(stitched chain id -> CIK, incl. delisted; static copy, same as AR_021..AR_043).
H1_NEW_DEBT (-1): 8-K (not 8-K/A) with Item 2.03 (creation of a direct financial obligation), the first 2.03 on the CIK in the
  prior 365 calendar days (same-day duplicates = one), and none of 2.01 (completed deal), 5.01 (change of control),
  2.04 (acceleration / default) on any 8-K of the CIK filed the same day. Registrants without SIC, financials / real estate
  (SIC 6000-6999, borrowing is their routine business; includes blank checks 6770) are excluded.
Event day d = the chain's first bar with d > filingDate (strictly after), d <= filingDate + 7 calendar days.
Book21-eligible on d: close >= 8 and close x avg_vol_20d >= 3 M. All inputs dated <= d (SIC is the current code).
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, multiprocessing as mp, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
m = pd.read_parquet(os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet"))[["ticker", "cik"]].drop_duplicates()
KEEP = {"2.01", "2.03", "2.04", "5.01"}
def scan(ciks):
    z = zipfile.ZipFile(SUB); names = set(z.namelist()); out = []
    for cik in ciks:
        n = f"CIK{cik}.json"
        if n not in names: continue
        d = json.loads(z.read(n))
        try: sic = int(str(d.get("sic") or "0"))
        except ValueError: sic = 0
        if sic == 0 or 6000 <= sic <= 6999: continue
        blks = [d["filings"]["recent"]] + [json.loads(z.read(f["name"])) for f in d["filings"].get("files", []) if f["name"] in names]
        for blk in blks:
            for f, fd, it in zip(blk["form"], blk["filingDate"], blk.get("items") or [""] * len(blk["form"])):
                if f == "8-K" and it and fd <= a.until:
                    out += [(cik, fd, s) for s in {s.strip() for s in str(it).split(",")} & KEEP]
    return out
ciks = sorted(set(m.cik))
with mp.get_context("fork").Pool(4) as pool:                 # own file handle per reader; result is sorted below
    rows = [r for part in pool.map(scan, [ciks[i::4] for i in range(4)]) for r in part]
R = pd.DataFrame(rows, columns=["cik", "fd", "item"]).drop_duplicates()
R["fd"] = pd.to_datetime(R.fd)
F = R[R.item == "2.03"][["cik", "fd"]].sort_values(["cik", "fd"]).reset_index(drop=True)
prev = F.groupby("cik").fd.shift(1)
F = F[prev.isna() | ((F.fd - prev).dt.days > 365)]
bad = R[R.item != "2.03"][["cik", "fd"]].drop_duplicates().assign(bad=1)
F = F.merge(bad, on=["cik", "fd"], how="left"); F = F[F.bad.isna()][["cik", "fd"]]
con = duckdb.connect(); con.execute("set memory_limit='5GB'; set threads=4")
con.register("F", F); con.register("M", m)
con.execute(f"""create temp table b as select ticker, sym, cast(d as date) d, close, close * avg_vol_20d dv
  from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0""")
con.execute(f"""copy (
  with ev as (select M.ticker, F.fd, min(b.d) d from F join M using (cik) join b on b.ticker = M.ticker
    where b.d > F.fd and b.d <= F.fd + interval 7 days group by 1, 2)
  select distinct b.sym, cast(b.d as varchar) d, 'H1_NEW_DEBT' arm from ev join b on b.ticker = ev.ticker and b.d = ev.d
  where b.close >= 8 and b.dv >= 3e6 order by 2, 1) to '{a.out}' (format parquet)""")
print("qualifying filings", len(F))
print("events", con.execute(f"select count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}'").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, count(*) from '{a.out}' group by 1 order by 1").fetchall())
