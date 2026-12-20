"""AR_036_FRIDAY_EVENING_8K — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Idea I058 (DellaVigna-Pollet 2009; Niessner 2015): managers time bad, non-earnings news into low-attention windows
(after the close before a weekend or an exchange holiday); the market under-reacts and the news is absorbed later.
SUB-UNIVERSE (__universe__) = every Book21-eligible (close >= 8, close*avg_vol_20d >= 3 M) event day of a NON-EARNINGS 8-K:
  · SEC submissions.zip, form exactly '8-K' (amendments excluded), listed under the company's own CIK, cut by acceptance date ≤ --until (filingDate not used) (data/cik_map.parquet,
    static ticker→CIK copy as AR_013/032/033), items non-empty (items exist from Aug 2004), items without 2.02, and no 2.02
    8-K of the same CIK accepted in the 5 calendar days before (backward only) (earnings-cluster filings removed).
  · acceptanceDateTime (UTC) → America/New_York; an exact-midnight stamp (date-only) is dropped.
  · event session d = the first session whose close (16:00 ET) is at or after the acceptance time (pre-open / intraday
    → that session; after the close or on a non-session date → the next session). Entry = Book21 next open after d.
  · sessions = dates with >= 500 stitched bars, read only <= --until (a filing whose d would fall after --until is dropped).
H1_BREAK (−1): the 8-K was accepted BEFORE d's own calendar date (after the close of the previous session p, i.e. evening /
  weekend / holiday) and the gap p → d is >= 3 calendar days (Friday or pre-holiday evening, weekend). The event is the
  close of the first session after the weekend, so the measured trade is the DELAYED drift, not the first reaction gap.
(A bad-news-item sub-arm was dropped before sealing on counts only: ~380 MINE events.)
Δ is measured inside the sub-universe: break-window 8-K days vs all other non-earnings 8-K days.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, re, json, zipfile, duckdb, numpy as np, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet")
m = pd.read_parquet(MAP)
z = zipfile.ZipFile(SUB); names = set(z.namelist())
rows = []
def add(cik, blk):
    n_ = len(blk.get("form", []))
    acc = blk.get("acceptanceDateTime") or [""] * n_; it = blk.get("items") or [""] * n_
    for f, fd, ac, items in zip(blk["form"], blk["filingDate"], acc, it):
        if f == "8-K" and ac:
            rows.append((cik, ac, items or ""))
for cik in sorted(set(m.cik)):
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n)); add(cik, d["filings"]["recent"])
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: add(cik, json.loads(z.read(fl["name"])))
F = pd.DataFrame(rows, columns=["cik", "acc", "items"]).drop_duplicates()
t = pd.to_datetime(F.acc, utc=True, errors="coerce").dt.tz_convert("America/New_York")
F["tdate"] = t.dt.strftime("%Y-%m-%d"); F["hm"] = t.dt.hour * 60 + t.dt.minute
F = F[t.notna() & (F.hm != 0) & (F.tdate <= a.until)].copy()
F["is202"] = F["items"].str.contains(r"(?:^|,)\s*2\.02")
# earnings-cluster removal (backward only): no 2.02 of the same CIK accepted in the prior 5 calendar days (same day incl.)
E2 = F[F.is202][["cik", "tdate"]].drop_duplicates(); E2["td"] = pd.to_datetime(E2.tdate)
F = F[(~F.is202) & (F["items"].str.strip() != "")].copy(); F["td"] = pd.to_datetime(F.tdate)
near = F.merge(E2[["cik", "td"]], on="cik", suffixes=("", "_e"))
near = near[((near.td - near.td_e).dt.days >= 0) & ((near.td - near.td_e).dt.days <= 5)][["cik", "acc"]].drop_duplicates()
F = F.merge(near.assign(x=1), on=["cik", "acc"], how="left"); F = F[F.x.isna()].drop(columns="x")
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
S = con.execute(f"""select cast(d as date) d from '{STITCHED}' where cast(d as date) <= date '{a.until}'
                    group by 1 having count(*) >= 500 order by 1""").fetchdf().d.astype(str).to_numpy()
Sd = pd.to_datetime(S)
td = F.tdate.to_numpy().astype(str); hm = F.hm.to_numpy()
# d = the first session whose close (16:00) is at or after the acceptance time (the news is in d's close; entry = next open)
pos = np.where(hm < 960, np.searchsorted(S, td, side="left"), np.searchsorted(S, td, side="right"))
ok = (pos >= 1) & (pos < len(S))                               # needs a previous session; no session after --until
F = F[ok].copy(); td = td[ok]; pos = pos[ok]
F["d"] = S[pos]
gap_prev = (Sd[pos] - Sd[pos - 1]).days.to_numpy()             # calendar days from the previous session p to d
# break-window filing: accepted after the close of p and before d's own date, across a weekend / holiday gap
F["brk"] = (td < F.d.to_numpy()) & (gap_prev >= 3)
G = F.groupby(["cik", "d"]).agg(brk=("brk", "max")).reset_index()
G["d"] = pd.to_datetime(G.d).dt.date
M = m[["ticker", "cik"]].drop_duplicates()
con.register("G", G); con.register("M", M)
con.execute(f"""
create temp table ev as
select b.sym, cast(b.d as date) d, max(G.brk) brk
from '{STITCHED}' b join M on M.ticker = b.ticker join G on G.cik = M.cik and G.d = cast(b.d as date)
where cast(b.d as date) <= date '{a.until}' and cast(b.d as date) >= date '2004-01-01'
  and b.close >= 8 and b.close * b.avg_vol_20d >= 3e6
group by 1, 2""")
con.execute(f"""
copy (
  select * from (
    select sym, cast(d as varchar) d, '__universe__' arm from ev
    union all select sym, cast(d as varchar), 'H1_BREAK' from ev where brk)
  order by 2, 1, 3
) to '{a.out}' (format parquet)""")
print("8-K non-earnings filings", len(F), "break", int(F.brk.sum()))
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, arm, count(*) from '{a.out}' group by 1, 2 order by 1, 2").fetchall())
