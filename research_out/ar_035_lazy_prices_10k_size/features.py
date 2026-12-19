"""AR_035_LAZY_PRICES_10K_SIZE — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Idea I056 (Cohen-Malloy-Nguyen 2020 'Lazy Prices'; Loughran-McDonald 2014 file size): firms change their annual report
mainly when something changes for the worse; investors skim and miss it, so 'changers' under-perform and near-identical
'non-changers' out-perform as the information resurfaces. Proxy: |Δ ln size| of the complete 10-K submission vs the
company's own previous 10-K (SEC submissions.zip field 'size').
Pairs: per CIK, original 10-K / 10-K405 filings (no amendments, no 10-KSB) sorted by filingDate; consecutive pair valid if
the gap is 300-450 calendar days, both sizes ≥ 20 kB, the same isXBRL AND isInlineXBRL flags (XBRL / iXBRL adoption =
structural size jump, excluded) and the same primary-document extension (.txt → .htm switch excluded).
Rank (causal, no full-sample statistics): pct = share of the trailing pool of valid pairs from ALL mapped CIKs with
filingDate in [fd − 365, fd] whose (dl, cik, fd) sorts below the pair's own (deterministic ties). Pool must hold ≥ 500 pairs.
Event day d = first bar of a mapped chain with d > filingDate and d ≤ filingDate + 7 calendar days, Book21-eligible on d
(close ≥ 8, close × avg_vol_20d ≥ 3 M).
H1_CHANGER (−1): pct ≥ 0.8 (top quintile of |Δ ln size|) → veto.
H2_SAME    (+1): pct < 0.2 (bottom quintile) → booster.
usage: python features.py --out data/events.parquet [--until YYYY-MM-DD]"""
import argparse, os, json, zipfile, bisect, math, duckdb, pandas as pd
ap = argparse.ArgumentParser(); ap.add_argument("--out", required=True); ap.add_argument("--until", default="2026-12-31")
a = ap.parse_args()
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SUB = "/Volumes/QUANT_RESEARCH/source_data/sec/submissions.zip"
MAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "cik_map.parquet")
FORMS = {"10-K", "10-K405"}
m = pd.read_parquet(MAP)
z = zipfile.ZipFile(SUB); names = set(z.namelist())
def ext(p):
    p = (p or "").lower(); return p.rsplit(".", 1)[-1] if "." in p else ""
pairs = []
for cik in sorted(set(m.cik)):
    n = f"CIK{cik}.json"
    if n not in names: continue
    d = json.loads(z.read(n)); blks = [d["filings"]["recent"]]
    for fl in d["filings"].get("files", []):
        if fl["name"] in names: blks.append(json.loads(z.read(fl["name"])))
    k = []
    for b in blks:
        pd_ = b.get("primaryDocument") or [""] * len(b["form"])
        for i, f in enumerate(b["form"]):
            fd = b["filingDate"][i]
            if f in FORMS and fd <= a.until:
                k.append((fd, b["accessionNumber"][i], int(b["size"][i] or 0), int(b["isXBRL"][i] or 0),
                          int(b["isInlineXBRL"][i] or 0), ext(pd_[i])))
    k = sorted(set(k))
    for p, c in zip(k, k[1:]):
        gap = (pd.Timestamp(c[0]) - pd.Timestamp(p[0])).days
        if 300 <= gap <= 450 and p[2] >= 20000 and c[2] >= 20000 and p[3] == c[3] and p[4] == c[4] and p[5] == c[5]:
            pairs.append((c[0], abs(math.log(c[2] / p[2])), cik))
P = pd.DataFrame(pairs, columns=["fd", "dl", "cik"]).drop_duplicates(["cik", "fd"])
P = P[P.fd >= "2002-01-01"].sort_values(["fd", "dl", "cik"]).reset_index(drop=True)
# trailing pool percentile: pool = pairs with fd' in [fd-365, fd] (same-day filings included, all public by fd's end)
fdt = pd.to_datetime(P.fd).values; keys = list(zip(P.dl, P.cik, P.fd))
pool, lo, hi, pct = [], 0, 0, []
N = len(P)
for i in range(N):
    while hi < N and fdt[hi] <= fdt[i]:
        bisect.insort(pool, keys[hi]); hi += 1
    while fdt[lo] < fdt[i] - pd.Timedelta(days=365).to_timedelta64():
        pool.pop(bisect.bisect_left(pool, keys[lo])); lo += 1
    pct.append(bisect.bisect_left(pool, keys[i]) / len(pool) if len(pool) >= 500 else None)
P["pct"] = pct
P = P[P.pct.notna()]
P["arm"] = None
P.loc[P.pct >= 0.8, "arm"] = "H1_CHANGER"
P.loc[P.pct < 0.2, "arm"] = "H2_SAME"
P = P[P.arm.notna()].copy(); P["fd"] = pd.to_datetime(P.fd).dt.date
M = m[["ticker", "cik"]].drop_duplicates()
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("P", P[["cik", "fd", "arm"]]); con.register("M", M)
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d from '{STITCHED}'
where cast(d as date) <= date '{a.until}' and cast(d as date) >= date '2003-06-01' and close >= 8 and close * avg_vol_20d >= 3e6""")
con.execute("""
create temp table ev as
select P.arm, b.sym, b.d, row_number() over (partition by P.cik, P.fd, M.ticker order by b.d) as r
from P join M on M.cik = P.cik join b on b.ticker = M.ticker and b.d > P.fd and b.d <= P.fd + interval 7 days""")
con.execute(f"""
copy (select distinct sym, cast(d as varchar) as d, arm from ev where r = 1 and d >= date '2004-01-01' order by 2, 1, 3)
to '{a.out}' (format parquet)""")
print("pairs", len(pairs), "ranked", len(P))
print("events", con.execute(f"select arm, count(*), count(distinct d), count(distinct sym), min(d), max(d) from '{a.out}' group by 1").fetchall())
print("by year", con.execute(f"select substr(d,1,4) y, arm, count(*) from '{a.out}' group by 1, 2 order by 1, 2").fetchall())
