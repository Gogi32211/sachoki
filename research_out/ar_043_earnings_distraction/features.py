"""AR_043_EARNINGS_DISTRACTION — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Idea I069 (Hirshleifer, Lim & Teoh 2009): more competing same-day earnings reports → weaker first response, more drift.
Release = 8-K (not 8-K/A) with item 2.02 in SEC submissions.zip (items exist from Aug 2004), one per CIK and filingDate.
COUNT(fd) = number of distinct registrants (ALL of submissions.zip, mapped or not) with a 2.02 8-K filed on fd.
CROWD percentile of a release = share of releases (release-weighted) filed in the 365 calendar days before fd whose own
  COUNT is below COUNT(fd) (ties count half); needs >= 300 calendar days of history. Busy = top third (pct >= 2/3).
Reaction of a mapped firm: s0 = first session >= fd (<= 7 days later); d = s0 + 1 session (covers after-close releases).
  AR = ln(c[d]/c[s0-1]) - same two-session EW mean over liquid chains; Z = AR / (std of the 60 daily log returns ending s0-1 * sqrt 2).
  A release with another 2.02 of the same CIK in the prior 30 days is dropped (follow-up filing).
SUB-UNIVERSE (__universe__) = Book21-eligible (close >= 8, close*avg_vol_20d >= 3 M) event days whose Z is in the top quintile of
  the Z's of eligible events with event day in the 365 days BEFORE d (strictly earlier, >= 200 events).
H1_CROWDED (+1) = universe events whose release day was busy. The contrast is crowded vs quieter days at an equally strong reaction.
Sessions = dates with >= 500 stitched bars, read only <= --until.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, multiprocessing as mp, duckdb, numpy as np, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
m = pd.read_parquet(os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet"))[["ticker", "cik"]].drop_duplicates()
def scan(names):
    z = zipfile.ZipFile(SUB); out = []
    for n in names:
        raw = z.read(n)
        if b"2.02" not in raw: continue
        d = json.loads(raw); blk = d if "-submissions-" in n else d["filings"]["recent"]
        for f, fd, it in zip(blk["form"], blk["filingDate"], blk.get("items") or [""] * len(blk["form"])):
            if f == "8-K" and it and fd <= a.until and "2.02" in {s.strip() for s in str(it).split(",")}: out.append((n[3:13], fd))
    return out
names = sorted(n for n in zipfile.ZipFile(SUB).namelist() if n.startswith("CIK"))
with mp.get_context("fork").Pool(4) as pool:                 # 4 readers, each its own file handle; result is sorted below
    rows = [r for part in pool.map(scan, [names[i::4] for i in range(4)]) for r in part]
F = pd.DataFrame(rows, columns=["cik", "fd"]).drop_duplicates().sort_values(["cik", "fd"]).reset_index(drop=True)
F["fd"] = pd.to_datetime(F.fd)
C = F.groupby("fd").size().sort_index()                      # competing releases per filing day
days = C.index; cnt = C.to_numpy(); pct = {}
for i, t in enumerate(days):
    if (t - days[0]).days < 300: continue
    j = days.searchsorted(t - pd.Timedelta(days=365)); w = cnt[j:i]
    if w.sum(): pct[t] = (w[w < cnt[i]].sum() + 0.5 * w[w == cnt[i]].sum()) / w.sum()
F["n"] = F.fd.map(C); F["pct"] = F.fd.map(pct)
prev = F.groupby("cik").fd.shift(1)
F = F[prev.isna() | ((F.fd - prev).dt.days > 30)]
F = F[F.pct.notna() & F.cik.isin(set(m.cik))].copy()
con = duckdb.connect(); con.execute("set memory_limit='5GB'; set threads=4")
con.execute(f"""create temp table b0 as select ticker, sym, cast(d as date) d, close,
  coalesce(close >= 8 and close * avg_vol_20d >= 3e6, false) liq
  from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0""")
con.execute("""create temp table cal as select d, row_number() over (order by d) k from
  (select d from b0 group by d having count(*) >= 500)""")
con.execute("""create temp table b as select b0.*, cal.k, ln(close / lag(close) over w) r1, lag(cal.k) over w k1
  from b0 join cal using (d) window w as (partition by ticker order by d, sym)""")
con.execute("""create temp table b2 as select *, lag(close, 2) over w c2, lag(k, 2) over w k2,
  stddev_samp(r1) over (partition by ticker order by d, sym rows between 61 preceding and 2 preceding) sd,
  count(r1) over (partition by ticker order by d, sym rows between 61 preceding and 2 preceding) nr
  from b window w as (partition by ticker order by d, sym)""")
con.execute("""create temp table mk as select d, avg(ln(close / c2)) mr from b2
  where liq and k2 = k - 2 and abs(ln(close / c2)) < 1.1 group by d having count(*) >= 200""")
con.register("F", F[["cik", "fd", "n", "pct"]]); con.register("M", m)
X = con.execute("""with e as (select F.cik, cast(F.fd as date) fd, F.n, F.pct, (select min(k) from cal where cal.d >= cast(F.fd as date)) k0 from F)
 select b2.sym, b2.d, max(e.pct) pct, max(e.n) n, max(round((ln(b2.close / b2.c2) - mk.mr) / (b2.sd * sqrt(2)), 8)) z
 from e join cal c0 on c0.k = e.k0 join M using (cik) join b2 on b2.ticker = M.ticker and b2.k = e.k0 + 1 join mk on mk.d = b2.d
 where date_diff('day', e.fd, c0.d) <= 7 and b2.k2 = b2.k - 2 and b2.nr = 60 and b2.sd > 0.002 and b2.liq
   and abs(ln(b2.close / b2.c2)) < 1.1
 group by 1, 2 order by 2, 1""").df()
X["d"] = pd.to_datetime(X.d); dd = X.d.to_numpy(); zz = X.z.to_numpy(); cut = np.full(len(X), np.nan)
for t in np.unique(dd):
    i = np.searchsorted(dd, t); j = np.searchsorted(dd, t - np.timedelta64(365, "D"))
    if i - j >= 200: cut[np.searchsorted(dd, t):np.searchsorted(dd, t, side="right")] = np.quantile(zz[j:i], 0.8)
U = X[X.z >= cut].copy(); U["d"] = U.d.dt.strftime("%Y-%m-%d")
E = pd.concat([U[["sym", "d"]].assign(arm="__universe__"), U[U.pct >= 2 / 3][["sym", "d"]].assign(arm="H1_CROWDED")])
E.drop_duplicates().sort_values(["d", "sym", "arm"]).to_parquet(a.out, index=False)
print("releases", len(F), "eligible", len(X), "universe", len(U), "crowded", int((U.pct >= 2 / 3).sum()))
U["y"] = U.d.str[:4]; U["busy"] = U.pct >= 2 / 3
print(U.groupby("y").agg(n=("z", "size"), busy=("busy", "sum"), days=("d", "nunique"), cnt=("n", "median"), z=("z", "median")).round(2).to_string())
print(U.groupby("busy").agg(n=("z", "size"), days=("d", "nunique"), z=("z", "median"), cnt=("n", "median")).round(2).to_string())
