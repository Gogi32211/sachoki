"""AR_038_POISON_PILL_303 — features (NO outcomes). Events (sym, d, arm) on the CLOSE of d; entry next open (Book21).
Source: SEC submissions.zip (8-K 'items' field, filingDate = public EDGAR date, current SIC). Item numbering from 2004-08-23.
Trigger: an 8-K (not 8-K/A) containing Item 3.03 (material modification to rights of security holders), the first 3.03
  on the CIK in the prior 365 calendar days, CIK mapped in data/cik_map.parquet (delist_v1 ref_tickers ticker -> CIK, incl.
  delisted, static copy as AR_021..AR_030), SIC != 6770. Filings co-filed with 2.01 (completed acquisition) or 5.01
  (change in control) are dropped (merger-completion paperwork, the stock usually stops trading — other mechanism).
Event day d = the chain's first bar strictly after the filing date, d <= filing date + 7 days; Book21-eligible on d
  (close >= 8 and close x avg_vol_20d >= 3 M).
H1_ALL_303 (-1): all such events (pills, reverse splits, charter / preferred / indenture changes = rights modification).
H2_PILL_LIKE (-1): subset whose trigger 8-K ALSO has Item 1.01 (material agreement = the rights agreement) and has none of
  1.02, 2.03 (debt), 3.02 (unregistered equity sale) — the item signature of a shareholder-rights-plan adoption.
De-dup: first-in-365 trigger already implies <= 1 event per chain per year; additionally one per chain per 21 sessions.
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
rows, sics = [], {}
def add(cik, blk):
    items = blk.get("items") or [""] * len(blk["form"])
    for f, fd, it in zip(blk["form"], blk["filingDate"], items):
        if f == "8-K" and it and fd <= a.until:
            s = {x.strip() for x in str(it).split(",")}
            if "3.03" in s:
                pill = int("1.01" in s and not (s & {"1.02", "2.03", "3.02", "2.01", "5.01"}))
                merger = int(bool(s & {"2.01", "5.01"}))
                rows.append((cik, fd, pill, merger))
names = sorted(n for n in z.namelist() if n.startswith("CIK") and n[3:13] in mapped)
for n in names:
    if "-submissions-" in n: continue
    d = json.loads(z.read(n))
    try: sic = int(str(d.get("sic") or "0"))
    except ValueError: sic = 0
    sics[n[3:13]] = sic
    add(n[3:13], d["filings"]["recent"])
for n in names:
    if "-submissions-" in n and sics.get(n[3:13], 0) != 6770:
        raw = z.read(n)
        if b"3.03" in raw: add(n[3:13], json.loads(raw))
F = pd.DataFrame(rows, columns=["cik", "fd", "pill", "merger"])
F = F.groupby(["cik", "fd"], as_index=False).agg(pill=("pill", "max"), merger=("merger", "max"))
F["fd"] = pd.to_datetime(F["fd"])
F = F[F.cik.map(sics).fillna(0) != 6770].sort_values(["cik", "fd"]).reset_index(drop=True)
F["prev"] = F.groupby("cik")["fd"].shift(1)
T = F[(F.prev.isna() | ((F["fd"] - F["prev"]).dt.days > 365)) & (F.merger == 0)][["cik", "fd", "pill"]]
T = T.merge(m[["ticker", "cik"]], on="cik")
con = duckdb.connect(); con.execute("set memory_limit='6GB'; set threads=4")
con.register("T", T)
con.execute(f"""
create temp table b as
select ticker, sym, cast(d as date) as d, close, close * avg_vol_20d as dv,
  row_number() over (partition by ticker order by d) as rn
from '{STITCHED}' where cast(d as date) <= date '{a.until}' and close > 0""")
P = con.execute("""
with e as (select T.ticker, T.fd, T.pill, min(b.d) as d from T join b on b.ticker = T.ticker
           where b.d > T.fd and b.d <= T.fd + interval 7 days group by 1, 2, 3)
select b.sym, b.ticker, b.d, b.rn, max(e.pill) as pill
from e join b on b.ticker = e.ticker and b.d = e.d
where b.close >= 8 and b.dv >= 3e6
group by 1, 2, 3, 4 order by 3, 2""").df()
out = []
for arm, sub in (("H1_ALL_303", P), ("H2_PILL_LIKE", P[P.pill == 1])):
    last = {}
    for r in sub.sort_values(["d", "ticker"]).itertuples():
        if r.ticker in last and r.rn - last[r.ticker] < 21: continue
        last[r.ticker] = r.rn; out.append((r.sym, str(r.d)[:10], arm))
E = pd.DataFrame(out, columns=["sym", "d", "arm"]).drop_duplicates().sort_values(["d", "sym", "arm"])
E.to_parquet(a.out, index=False)
print("3.03 filing-days", len(F), "triggers (mapped, non-merger)", len(T), "liquid rows", len(P))
print(E.groupby("arm").agg(n=("sym", "size"), days=("d", "nunique"), syms=("sym", "nunique"), lo=("d", "min"), hi=("d", "max")))
print(E.assign(y=E.d.str[:4]).groupby(["arm", "y"]).agg(n=("sym", "size")).unstack(0).to_string())
