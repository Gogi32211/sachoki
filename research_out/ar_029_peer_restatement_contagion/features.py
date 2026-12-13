"""AR_029_PEER_RESTATEMENT_CONTAGION — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip (8-K 'items' field, filingDate, current SIC). Map: data/cik_map.parquet = delist_v1
ref_tickers (ticker = stitched chain id -> CIK, incl. delisted), static copy (same as AR_021..AR_028).
SIC 6770 (blank check) and no-SIC filers excluded everywhere.
Restatement trigger (AR_021 H1 definition): 8-K (not 8-K/A) containing Item 4.02 (non-reliance), the first 4.02 on the
  CIK in the prior 365 calendar days; trigger date t = filingDate.
Peers: every OTHER mapped CIK whose SIC shares the first 3 digits with the restater (current SIC; static = known caveat).
Peer event day d = the peer chain's first bar with d > t (strictly after), d <= t + 7 calendar days; Book21-eligible
  on d (close >= 8 and close x avg_vol_20d >= 3 M). A peer that is itself a 4.02 trigger within +-7 days is dropped.
H1_PEER_ALL (-1): all such peer events.
H2_PEER_VISIBLE (-1): peer events whose restater is itself a visible listed firm: its chain is Book21-eligible
  (close >= 8, close x avg_vol_20d >= 3 M) on ITS first bar d_r after t, with d_r <= d (Gleason-Jenkins-Johnson:
  contagion concentrates on restatements by larger firms). Restaters without bars cannot qualify for H2.
  (Pre-seal redesign: a 'restater fell <= -5 %' arm had only 68 MINE days < 100 floor; this visible-restater arm
  294 MINE / 172 VERIFY days < 200 VERIFY floor — both dropped before any outcome; NOT emitted. Study is k = 1.)
De-dup (each arm separately): one event per peer chain per 21 of its own sessions (greedy in time = causal).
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
rows, sics = [], {}
def add(cik, blk):
    items = blk.get("items") or [""] * len(blk["form"])
    for f, fd, it in zip(blk["form"], blk["filingDate"], items):
        if f == "8-K" and it and fd <= a.until:
            its = {s.strip() for s in str(it).split(",")}
            if "4.02" in its: rows.append((cik, fd))
for cik in ciks:
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n))
    try: sic = int(str(d.get("sic") or "0"))
    except ValueError: sic = 0
    if sic == 0 or sic == 6770: continue
    sics[cik] = sic // 10
    add(cik, d["filings"]["recent"])
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: add(cik, json.loads(z.read(fl["name"])))
F = pd.DataFrame(rows, columns=["cik", "fd"]).drop_duplicates()
F["fd"] = pd.to_datetime(F["fd"])
F = F.sort_values(["cik", "fd"]).reset_index(drop=True)
F["prev"] = F.groupby("cik")["fd"].shift(1)
T = F[F.prev.isna() | ((F["fd"] - F["prev"]).dt.days > 365)][["cik", "fd"]].copy()
T["sic3"] = T.cik.map(sics)
S = pd.DataFrame({"cik": list(sics), "sic3": list(sics.values())})
mm = m[m.cik.isin(sics)]
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("T", T); con.register("S", S); con.register("M", mm); con.register("F", F[["cik", "fd"]])
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv,
  close / lag(close) over (partition by ticker order by d) - 1 as r1,
  row_number() over (partition by ticker order by d) as rn
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0""")
# restater reaction on its own first bar after t
con.execute("""
create temp table rr as
select cik, fd, d_r, vis from (
  select T.cik, T.fd, b.d as d_r, (b.close >= 8 and b.dv >= 3e6) as vis, row_number() over (partition by T.cik, T.fd, M.ticker order by b.d) k
  from T join M on M.cik = T.cik join b on b.ticker = M.ticker
  where b.d > T.fd and b.d <= T.fd + interval 7 days) where k = 1""")
con.execute("""
create temp table pe as
select M.ticker, T.cik as rcik, T.fd, min(b.d) as d
from T join S on S.sic3 = T.sic3 and S.cik <> T.cik join M on M.cik = S.cik join b on b.ticker = M.ticker
where b.d > T.fd and b.d <= T.fd + interval 7 days
  and not exists (select 1 from F where F.cik = S.cik and F.fd between T.fd - interval 7 days and T.fd + interval 7 days)
group by 1, 2, 3""")
P = con.execute("""
select b.sym, b.ticker, b.d, b.rn,
  max(case when rr.vis and rr.d_r <= pe.d then 1 else 0 end) as hit
from pe join b on b.ticker = pe.ticker and b.d = pe.d
left join rr on rr.cik = pe.rcik and rr.fd = pe.fd
where b.close >= 8 and b.dv >= 3e6
group by 1, 2, 3, 4 order by 3, 2""").df()
out = []
for arm, sub in (("H1_PEER_ALL", P),):
    last = {}
    for r in sub.sort_values(["d", "ticker"]).itertuples():
        if r.ticker in last and r.rn - last[r.ticker] < 21: continue
        last[r.ticker] = r.rn; out.append((r.sym, str(r.d)[:10], arm))
E = pd.DataFrame(out, columns=["sym", "d", "arm"]).drop_duplicates().sort_values(["d", "sym", "arm"])
E.to_parquet(a.out, index=False)
print("4.02 dates", len(F), "triggers", len(T), "peer-day rows", len(P))
print(E.groupby("arm").agg(n=("sym", "size"), days=("d", "nunique"), syms=("sym", "nunique"), lo=("d", "min"), hi=("d", "max")))
print(E.assign(y=E.d.str[:4]).groupby(["arm", "y"]).size().unstack(0).to_string())
