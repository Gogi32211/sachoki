"""AR_030_BANKRUPTCY_PEER_CONTAGION_103 — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip (8-K 'items' field, filingDate, current SIC). Item numbering exists from 2004-08-23.
Bankruptcy trigger: 8-K (not 8-K/A) containing Item 1.03 (bankruptcy or receivership), the first 1.03 on the CIK in the
  prior 365 calendar days; trigger date t = filingDate. Triggers are taken from EVERY registrant in submissions.zip
  (bankrupt firms are often unlisted / debt-only registrants), with a SIC, SIC != 6770 (blank check).
Peers: every OTHER CIK of data/cik_map.parquet (= delist_v1 ref_tickers, ticker = stitched chain id -> CIK, incl.
  delisted; static copy, same as AR_021..AR_029) whose SIC shares the first 3 digits with the bankrupt firm (current SIC;
  static = known caveat). A peer with its own 1.03 filing in [t - 365 d, t] is dropped (it is a failing firm itself).
Peer event day d = the peer chain's first bar with d > t (strictly after), d <= t + 7 calendar days; Book21-eligible
  on d (close >= 8 and close x avg_vol_20d >= 3 M).
H1_PEER_ALL (-1): all such peer events.
H2_PEER_WAVE (-1): peer events whose trigger is at least the SECOND distinct bankrupt CIK in that SIC3 within the 90
  calendar days ending at t (industry-wide distress wave = common shock, not one idiosyncratic failure).
  (Pre-seal redesign, counts only: H2 has 334 MINE days but 175 VERIFY days < 200 VERIFY floor -> dropped before any
  outcome; NOT emitted. Study is k = 1.)
De-dup (each arm separately): one event per peer chain per 21 of its own sessions (greedy in time = causal).
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet")
m = pd.read_parquet(MAP)
mapped = set(m.cik)
z = zipfile.ZipFile(SUB)
rows, sics, extra = [], {}, []
def add(cik, blk):
    items = blk.get("items") or [""] * len(blk["form"])
    for f, fd, it in zip(blk["form"], blk["filingDate"], items):
        if f == "8-K" and it and fd <= a.until:
            if "1.03" in {s.strip() for s in str(it).split(",")}: rows.append((cik, fd))
for n in sorted(z.namelist()):
    if not n.startswith("CIK"): continue
    if "-submissions-" in n:
        extra.append(n); continue
    cik = n[3:13]
    raw = z.read(n)
    if cik not in mapped and b"1.03" not in raw: continue
    d = json.loads(raw)
    try: sic = int(str(d.get("sic") or "0"))
    except ValueError: sic = 0
    if sic == 0 or sic == 6770: continue
    sics[cik] = sic // 10
    add(cik, d["filings"]["recent"])
for n in extra:
    cik = n[3:13]
    if cik not in sics: continue
    raw = z.read(n)
    if b"1.03" in raw: add(cik, json.loads(raw))
F = pd.DataFrame(rows, columns=["cik", "fd"]).drop_duplicates()
F["fd"] = pd.to_datetime(F["fd"])
F = F.sort_values(["cik", "fd"]).reset_index(drop=True)
F["prev"] = F.groupby("cik")["fd"].shift(1)
T = F[F.prev.isna() | ((F["fd"] - F["prev"]).dt.days > 365)][["cik", "fd"]].copy()
T["sic3"] = T.cik.map(sics)
mm = m[m.cik.isin(sics)].copy()
S = pd.DataFrame({"cik": sorted(set(mm.cik))}); S["sic3"] = S.cik.map(sics)
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("T0", T); con.register("S", S); con.register("M", mm); con.register("F", F[["cik", "fd"]])
con.execute("""
create temp table T as
select a.cik, a.fd, a.sic3,
  (select count(distinct b.cik) from T0 b where b.sic3 = a.sic3 and b.fd <= a.fd and b.fd >= a.fd - interval 90 days) as nwave
from T0 a""")
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv,
  row_number() over (partition by ticker order by d) as rn
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0""")
con.execute("""
create temp table pe as
select M.ticker, T.cik as rcik, T.fd, T.nwave, min(b.d) as d
from T join S on S.sic3 = T.sic3 and S.cik <> T.cik join M on M.cik = S.cik join b on b.ticker = M.ticker
where b.d > T.fd and b.d <= T.fd + interval 7 days
  and not exists (select 1 from F where F.cik = S.cik and F.fd between T.fd - interval 365 days and T.fd)
group by 1, 2, 3, 4""")
P = con.execute("""
select b.sym, b.ticker, b.d, b.rn, max(case when pe.nwave >= 2 then 1 else 0 end) as wave
from pe join b on b.ticker = pe.ticker and b.d = pe.d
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
print("1.03 dates", len(F), "triggers", len(T), "mapped triggers", int(T.cik.isin(mapped).sum()), "peer-day rows", len(P))
print(E.groupby("arm").agg(n=("sym", "size"), days=("d", "nunique"), syms=("sym", "nunique"), lo=("d", "min"), hi=("d", "max")))
print(E.assign(y=E.d.str[:4]).groupby(["arm", "y"]).agg(n=("sym", "size"), days=("d", "nunique")).unstack(0).to_string())
